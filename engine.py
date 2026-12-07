"""
MiniDM Engine v2 — Maximum Download Performance Engine
Dynamic chunk scheduling + adaptive connections + strict range validation.

Drop-in replacement for the Download class in app.py: keeps the same
public surface (run, pause, resume, cancel, stop, thread, final_path,
paused, cancelled) and the same on-disk layout contract:
  {final_path}.c{i}.part  -> one file per chunk index
  state/{did}.json        -> {"url","file","chunks":[...],"headers"}

Chunk state is persisted as one JSON per download inside the state file:
  chunks: [{"start": int, "end": int, "done": bytes}, ...]
Parts (.part files) keep names c{i}.part for UI compatibility, where i is
the chunk index. Resume works per chunk.
"""

import http.client
import json
import os
import re
import threading
import time
import traceback
import urllib.error
import urllib.request
from urllib.parse import unquote, urlparse

try:
    import pycurl  # optional fast transport
    _HAVE_PYCURL = True
except ImportError:
    _HAVE_PYCURL = False

_HTTP_ERRORS = (urllib.error.URLError, ConnectionError, TimeoutError,
                OSError, http.client.HTTPException)

# ================= tuning constants =================

CHUNK_SIZE = 4 << 20            # 4 MB read buffer (was 1 MB)
BLOCK_SIZE = 64 << 20           # 64 MB dynamic blocks
MIN_BLOCK = 16 << 20            # tail blocks may shrink to this
RETRY_DELAY = 5.0               # seg entre retentativas
PROBE_TIMEOUT = 30
FLUSH_EVERY = 64 << 20          # (mantido p/ compat) fsync agora so no fim
STATE_SAVE_EVERY = 8.0          # persist chunk progress at most every 8s

# adaptive connection ladder
CONN_LADDER = [4, 8, 16, 32]
CONN_WINDOW = 2.5               # seconds per speed sample
CONN_ROUNDS = 2                 # samples per rung before deciding
ADAPTIVE_MIN_SIZE = 1 << 30     # files smaller than 1 GB: fixed 16 conns,
                                # no ladder (ladder wastes ~10s on small files)
CONN_GAIN = 1.10                # >10% sustained gain required to climb
CONN_DROP = 0.85                # sustained loss below 85% -> back off

# global concurrency governor
GOV_MAX_TOTAL_CONNS = 48        # shared cap across simultaneous downloads
GOV_MIN_PER_DL = 4

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")


def log(msg):
    """Use app.log when available (engine is imported by app)."""
    try:
        import __main__ as _m
        if hasattr(_m, "log"):
            _m.log(msg)
            return
    except Exception:
        pass
    try:
        import app as _app
        _app.log(msg)
    except Exception:
        print(f"[engine] {msg}", flush=True)


class _RangeIgnored(Exception):
    """Server answered 200 to a Range request."""


def parse_filename(cd):
    m = re.search(r"filename\*=(?:UTF-8''|utf-8'')([^;]+)", cd or "")
    if m:
        return unquote(m.group(1).strip('" '))
    m = re.search(r'filename="?([^";]+)"?', cd or "")
    return m.group(1).strip() if m else None


def safe_name(name):
    name = unquote(name or "download.bin")
    name = re.sub(r'[\\/:*?"<>|]', "_", name).strip() or "download.bin"
    if len(name) > 180:
        base, ext = os.path.splitext(name)
        name = base[:170] + ext
    return name


def unique_path(path):
    if not os.path.exists(path):
        return path
    base, ext = os.path.splitext(path)
    for i in range(1, 1000):
        p = f"{base} ({i}){ext}"
        if not os.path.exists(p):
            return p
    return f"{base} ({time.time()}){ext}"


def _headers_dict(headers=None, range_start=None, range_end=None,
                  validator=None):
    h = {
        "User-Agent": UA,
        "Accept": "*/*",
        "Accept-Encoding": "identity",
        "Connection": "keep-alive",
    }
    if headers:
        h.update({k: v for k, v in headers.items()})
    if range_start is not None:
        h["Range"] = f"bytes={range_start}-{range_end if range_end is not None else ''}"
    if validator:
        h["If-Range"] = validator
    return h


def _make_request(url, headers):
    return urllib.request.Request(url, headers=headers)


# ================= global connection governor =================

class Governor:
    """Tracks how many connections all active downloads are using so that
    several simultaneous downloads share bandwidth without chaos."""

    def __init__(self):
        self._lock = threading.Lock()
        self._used = 0

    def acquire(self, want):
        with self._lock:
            grant = min(want, max(0, GOV_MAX_TOTAL_CONNS - self._used))
            self._used += grant
            return grant

    def release(self, n):
        with self._lock:
            self._used = max(0, self._used - n)


_governor = Governor()


# ================= state-file claim registry =================
# A paused/interrupted download must never be "adopted" by another download
# that happens to start while its state JSON is still on disk.

_claims_lock = threading.Lock()
_claimed_states = set()


def _norm_path(path):
    return os.path.normcase(os.path.abspath(path))


def _claim_state(path):
    key = _norm_path(path)
    with _claims_lock:
        if key in _claimed_states:
            return False
        _claimed_states.add(key)
        return True


def _release_state(path):
    if not path:
        return
    with _claims_lock:
        _claimed_states.discard(_norm_path(path))


def _url_key(url):
    """Host+path identity of a URL (query/token is ignored on purpose)."""
    try:
        p = urlparse(url or "")
        return (p.scheme.lower(), p.netloc.lower(), p.path)
    except Exception:
        return url


def _strip_dup_suffix(name):
    base, ext = os.path.splitext(name or "")
    base = re.sub(r" \(\d+\)$", "", base)
    return (base + ext).lower()


# ================= chunk model =================

class Chunk:
    __slots__ = ("index", "start", "end", "done")

    def __init__(self, index, start, end, done=0):
        self.index = index
        self.start = start
        self.end = end          # inclusive
        self.done = done

    @property
    def size(self):
        return self.end - self.start + 1

    @property
    def remaining(self):
        return self.size - self.done

    @property
    def complete(self):
        return self.done >= self.size


# ================= the engine =================

class Download:
    """
    Dynamic-block multi-connection downloader.

    - File is split into BLOCK_SIZE blocks (dynamic scheduling: a worker
      that finishes a block immediately picks the next pending one, so a
      slow connection never holds a fixed region hostage).
    - Connection count adapts: starts at 4, climbs the ladder
      (4 -> 8 -> 16 -> 32) while sustained speed improves, backs off when
      it does not. Never opens connections without measurable benefit.
    - Strict Range validation: requires 206 + correct Content-Range and
      validates bytes received; falls back to single-stream when the
      server ignores ranges.
    - ETag/Last-Modified used as If-Range validator on reconnects so a
      changed remote file cannot corrupt assembled output.
    """

    def __init__(self, did, url, headers=None, download_dir=None,
                 state_dir=None, resume_path=None):
        self.did = did
        self.source_url = url          # original URL (before redirects)
        self.url = url
        self.headers = dict(headers or {})
        self.download_dir = download_dir
        self.state_dir = state_dir
        self._resume_path = resume_path  # exact state file (crash recovery)
        self._claimed_path = None
        self._cleanup_started = False
        self._range_lost = False
        self.final_path = None
        self.total = None
        self.chunks = []            # list[Chunk]
        self._chunk_order = []      # chunk indices in file order (for UI)
        self.state_path = None
        self.stop_flag = threading.Event()
        self._pause_event = threading.Event()
        self._pause_event.set()
        self.paused = False
        self.cancelled = False
        self.assemble_lock = threading.Lock()
        self.thread = threading.Thread(target=self.run, daemon=True,
                                       name=f"dl-{did}")

        self._validator = None      # ETag or Last-Modified for If-Range
        self._supports_range = False
        self._conn_level = 0        # index into CONN_LADDER
        self._active_conns = 0
        self._work = None           # queue of pending chunk indices
        self._work_lock = threading.Lock()
        self._save_lock = threading.Lock()
        self._completed = False
        self._last_save = 0.0
        self._bytes_sample_base = 0
        self._etag_seen = False

    # ---------- probing ----------

    def _resolve_url(self):
        """Follow redirects manually so we can capture final URL + headers."""
        try:
            req = _make_request(self.url, _headers_dict(self.headers))
            opener = urllib.request.build_opener(_NoRedirect())
            with opener.open(req, timeout=PROBE_TIMEOUT) as r:
                return r.geturl(), dict(r.headers)
        except _RedirectCaught as e:
            return e.url, {}
        except _HTTP_ERRORS:
            return self.url, {}

    def _probe(self):
        """Return (total, supports_range, filename, validator)."""
        filename = None
        validator = None
        # 1) range probe
        try:
            req = _make_request(self.url,
                                _headers_dict(self.headers, 0, 0))
            with urllib.request.urlopen(req, timeout=PROBE_TIMEOUT) as r:
                hdrs = r.headers
                filename = parse_filename(hdrs.get("Content-Disposition", ""))
                validator = hdrs.get("ETag") or hdrs.get("Last-Modified")
                if r.getcode() == 206:
                    m = re.match(r"bytes\s+\d+-\d+/(\d+)",
                                 hdrs.get("Content-Range", ""))
                    if m:
                        return int(m.group(1)), True, filename, validator
                elif r.getcode() == 200:
                    # server ignored range on probe — remember that
                    size = hdrs.get("Content-Length", "")
                    return (int(size) if size.isdigit() else None), \
                        False, filename, validator
        except _HTTP_ERRORS:
            pass
        # 2) plain probe
        req = _make_request(self.url, _headers_dict(self.headers))
        with urllib.request.urlopen(req, timeout=PROBE_TIMEOUT) as r:
            hdrs = r.headers
            filename = filename or parse_filename(
                hdrs.get("Content-Disposition", ""))
            validator = validator or hdrs.get("ETag") \
                or hdrs.get("Last-Modified")
            size = hdrs.get("Content-Length", "")
            return (int(size) if size.isdigit() else None), \
                self._supports_range, filename, validator

    # ---------- main cycle ----------

    def run(self):
        try:
            self.url, resp_headers = self._resolve_url()

            total, supports_range, cd_name, validator = None, False, None, None
            try:
                total, supports_range, cd_name, validator = self._probe()
                self.total = total
                self._supports_range = supports_range
                self._validator = validator
            except _HTTP_ERRORS as e:
                log(f"[{self.did}] probe failed ({e!r}); "
                    f"no size info")

            # Crash recovery: only the exact state file handed to us by the
            # starter may be adopted. New downloads may adopt a saved state
            # only when URL *and* size/filename clearly refer to the same
            # file -- never "the first JSON in state/".
            pending = (self._load_pending(self._resume_path)
                       if self._resume_path else self._find_pending(cd_name))

            if pending and not self._resume_path and \
                    self._pending_mismatch(pending, total, cd_name):
                log(f"[{self.did}] ignoring unrelated saved state: "
                    f"{os.path.basename(pending.get('file') or '?')}")
                self._release_claim()
                pending = None

            if pending:
                self.final_path = pending["file"]
                self.state_path = pending["_path"]
                if not self.total:
                    self.total = total
                self._load_chunks(pending)
                self._save_state()
                log(f"[{self.did}] resuming: "
                    f"{os.path.basename(self.final_path)} "
                    f"({self._chunks_done()}/{len(self.chunks)} blocks)")
            else:
                if total is None and not self._resume_path:
                    raise OSError("nao foi possivel descobrir o tamanho "
                                  "do arquivo")
                filename = safe_name(
                    cd_name or os.path.basename(urlparse(self.url).path))
                if not os.path.splitext(filename)[1]:
                    filename += ".bin"
                self.final_path = unique_path(
                    os.path.join(self.download_dir, filename))
                self.state_path = os.path.join(self.state_dir,
                                               f"{self.did}.json")
                self._plan_chunks()
                self._save_state()

            n_chunks = len(self.chunks)
            real_total = self.total or sum(c.size for c in self.chunks) or 0
            set_status(self.did, url=self.url, file=self.final_path,
                       total=real_total, status="downloading",
                       parts_total=n_chunks, parts_done=self._chunks_done(),
                       done_bytes=self._bytes_done(), speed=0)
            log(f"[{self.did}] {os.path.basename(self.final_path)} "
                f"({real_total/1e9:.2f} GB, {n_chunks} blocks, "
                f"range={'sim' if self._supports_range else 'NAO'}, "
                f"pycurl={'sim' if _HAVE_PYCURL else 'nao'})")

            # no range support -> honest single-stream fallback
            if not self._supports_range or n_chunks == 1:
                self._single_stream()
            else:
                self._adaptive_phase()
                if self._range_lost and not self.stop_flag.is_set():
                    self._collapse_to_single_stream()
                    self._single_stream()

            if self.stop_flag.is_set():
                return
            self._pause_event.wait()
            self._assemble_loop()
        except Exception:
            set_status(self.did, status="error")
            log(f"[{self.did}] ERRO:\n{traceback.format_exc()}")
        finally:
            if not self._cleanup_started:
                self._release_claim()

    # ---------- dynamic block planning ----------

    def _plan_chunks(self):
        total = self.total or 0
        if not self._supports_range or not total:
            self.chunks = [Chunk(0, 0, max(total - 1, 0))]
            self._rebuild_queue()
            return
        n_blocks = max(1, total // BLOCK_SIZE)
        # cap block count so state stays manageable on huge files
        n_blocks = min(n_blocks, 4096)
        self.chunks = []
        pos = 0
        idx = 0
        remaining = total
        while remaining > 0:
            size = min(BLOCK_SIZE, remaining)
            if remaining - size < MIN_BLOCK:
                # absorb the tail into the last block
                size = remaining
            self.chunks.append(Chunk(idx, pos, pos + size - 1))
            pos += size
            remaining -= size
            idx += 1
        self._rebuild_queue()

    def _rebuild_queue(self):
        self._work = [c.index for c in self.chunks if not c.complete]

    # ---------- state persistence ----------

    @staticmethod
    def _state_total(st):
        chunks = st.get("chunks")
        if chunks:
            try:
                return sum(int(c["end"]) - int(c["start"]) + 1
                           for c in chunks)
            except (KeyError, TypeError, ValueError):
                return None
        total = 0
        for r in st.get("ranges") or []:
            if len(r) < 2 or r[1] is None:
                return None
            total += int(r[1]) - int(r[0]) + 1
        return total or st.get("total") or None

    @staticmethod
    def _state_has_parts(st):
        file_path = st.get("file")
        if not file_path:
            return False
        n = len(st.get("chunks") or st.get("ranges") or [])
        for i in range(n):
            if os.path.exists(f"{file_path}.c{i}.part"):
                return True
        return False

    def _read_state(self, path):
        try:
            with open(path, encoding="utf-8") as f:
                st = json.load(f)
            if not (st.get("file") and
                    (st.get("chunks") or st.get("ranges"))):
                return None
            return st
        except (OSError, json.JSONDecodeError):
            return None

    def _discard_state(self, path):
        try:
            os.remove(path)
        except OSError:
            pass

    def _load_pending(self, path):
        """Load one exact state file (used for crash recovery)."""
        if not path or not os.path.exists(path):
            return None
        st = self._read_state(path)
        if not st:
            self._discard_state(path)
            return None
        # Nothing on disk to resume (canceled/cleaned elsewhere) -> drop it.
        if os.path.exists(st["file"]) or not self._state_has_parts(st):
            self._discard_state(path)
            return None
        if not _claim_state(path):
            return None
        st["_path"] = path
        self._claimed_path = path
        return st

    def _matches_source(self, st):
        saved = st.get("source_url") or st.get("url")
        if not saved:
            return False
        if saved in (self.source_url, self.url):
            return True
        return (_url_key(saved) == _url_key(self.source_url) or
                _url_key(saved) == _url_key(self.url))

    def _pending_mismatch(self, st, total, cd_name):
        """True when a state file clearly belongs to a different file."""
        state_total = self._state_total(st)
        if total and state_total and total != state_total:
            return True
        if cd_name and st.get("file"):
            want = _strip_dup_suffix(safe_name(cd_name))
            have = _strip_dup_suffix(os.path.basename(st["file"]))
            if want and have and want != have:
                return True
        return False

    def _find_pending(self, cd_name=None):
        """Find a saved state that matches THIS download (never a random one)."""
        try:
            files = os.listdir(self.state_dir)
        except OSError:
            return None
        for fn in files:
            if not fn.endswith(".json"):
                continue
            path = os.path.join(self.state_dir, fn)
            st = self._read_state(path)
            if not st:
                self._discard_state(path)
                continue
            if not self._matches_source(st):
                continue
            if os.path.exists(st["file"]):
                # already completed: orphan state
                self._discard_state(path)
                continue
            if not self._state_has_parts(st):
                # canceled download whose JSON survived (old bug): no
                # progress left on disk, so it must never be revived.
                self._discard_state(path)
                continue
            if self._pending_mismatch(st, self.total, cd_name):
                continue
            if not _claim_state(path):
                continue  # another live download owns it
            st["_path"] = path
            self._claimed_path = path
            return st
        return None

    def _release_claim(self):
        if self._claimed_path:
            _release_state(self._claimed_path)
            self._claimed_path = None

    def _load_chunks(self, st):
        chunks = st.get("chunks")
        if chunks:
            self.chunks = [Chunk(i, c["start"], c["end"], c.get("done", 0))
                           for i, c in enumerate(chunks)]
        else:
            # legacy fixed-range state: one chunk per range
            self.chunks = [Chunk(i, r[0], r[1] if len(r) > 1 else None)
                           for i, r in enumerate(st["ranges"])]
        # A state with several blocks could only have been created against a
        # range-capable server. If the probe fails temporarily while resuming,
        # do not fall back to single-stream (that would restart part 0 and
        # leave the other parts orphaned).
        if len(self.chunks) > 1:
            self._supports_range = True
        # done vem SEMPRE do tamanho real em disco: o state pode estar
        # a frente do arquivo (cache do OS perdido em queda de energia)
        for c in self.chunks:
            if c.end is not None:
                p = self._chunk_file(c.index)
                real = os.path.getsize(p) if os.path.exists(p) else 0
                c.done = min(real, c.size)
        self.total = self.total or sum(c.size for c in self.chunks if c.end is not None) or None
        self._rebuild_queue()

    def _save_state(self):
        # A canceled download must never recreate its state JSON behind the
        # cleanup thread's back (that is what made canceled files resurrect
        # on the next launch).
        if self.cancelled or not self.state_path:
            return
        with self._save_lock:
            if self.cancelled:
                return
            tmp_path = self.state_path + ".tmp"
            try:
                if self.state_dir:
                    os.makedirs(self.state_dir, exist_ok=True)
                with open(tmp_path, "w", encoding="utf-8") as f:
                    json.dump({
                        "url": self.url,
                        "source_url": self.source_url,
                        "file": self.final_path,
                        "total": self.total,
                        "chunks": [{"start": c.start, "end": c.end,
                                    "done": c.done} for c in self.chunks],
                        "headers": self.headers,
                    }, f)
                    f.flush()
                os.replace(tmp_path, self.state_path)
                self._last_save = time.time()
            except OSError:
                try:
                    os.remove(tmp_path)
                except OSError:
                    pass

    def _maybe_save(self, force=False):
        if self.cancelled:
            return
        if force or time.time() - self._last_save >= STATE_SAVE_EVERY:
            self._save_state()

    # ---------- chunk file helpers (UI-compatible naming) ----------

    def _chunk_file(self, i):
        return f"{self.final_path}.c{i}.part"

    def _chunks_done(self):
        return sum(1 for c in self.chunks if c.complete)

    def _bytes_done(self):
        return sum(c.done for c in self.chunks)

    def _parts_detail(self):
        return [{
            "i": c.index,
            "done": c.done,
            "expected": c.size,
            "speed": 0,
            "complete": c.complete,
        } for c in self.chunks]

    # ---------- single-stream fallback ----------

    def _single_stream(self):
        c = self.chunks[0]
        part = self._chunk_file(0)
        cur = os.path.getsize(part) if os.path.exists(part) else 0
        last_report = time.monotonic()
        last_done = cur
        while not self.stop_flag.is_set():
            self._pause_event.wait()
            if self.stop_flag.is_set():
                return
            try:
                req = _make_request(self.url, _headers_dict(
                    self.headers, range_start=cur,
                    validator=self._validator if cur else None))
                with urllib.request.urlopen(req, timeout=60) as r:
                    if r.getcode() == 206:
                        self._validate_range(r, cur, None)
                    elif cur and r.getcode() == 200:
                        with open(part, "wb"):
                            pass
                        cur = 0
                        c.done = 0
                        last_done = 0
                    with open(part, "ab", buffering=CHUNK_SIZE) as f:
                        while not self.stop_flag.is_set():
                            if not self._pause_event.wait(timeout=1.0):
                                continue
                            buf = r.read(CHUNK_SIZE)
                            if not buf:
                                break
                            f.write(buf)
                            cur += len(buf)
                            c.done = cur
                            self._maybe_save()
                            now = time.monotonic()
                            elapsed = now - last_report
                            if elapsed >= 0.5 and not self.stop_flag.is_set():
                                speed = max(0, cur - last_done) / elapsed
                                if self.paused:
                                    set_status(self.did, done_bytes=cur, speed=0)
                                else:
                                    set_status(self.did, done_bytes=cur, speed=speed,
                                               status="downloading")
                                last_report, last_done = now, cur
                if self.total is None or cur >= (self.total or 0):
                    break
            except _RangeIgnored:
                # range silently ignored mid-stream: restart single stream
                with open(part, "wb"):
                    pass
                cur = 0
                c.done = 0
                last_done = 0
            except _HTTP_ERRORS as e:
                if self.stop_flag.is_set():
                    return
                if not self.paused:
                    set_status(self.did, status="reconnecting", speed=0)
                log(f"[{self.did}] stream dropped ({e!r}); "
                    f"resuming em {RETRY_DELAY:.0f}s de {cur:,} bytes")
                time.sleep(RETRY_DELAY)
        self._save_state()

    # ---------- adaptive multi-connection phase ----------

    def _collapse_to_single_stream(self):
        """Server stopped honoring Range: keep the contiguous bytes already
        written to block 0 and fetch the rest through one connection."""
        first = self.chunks[0] if self.chunks else None
        if first is None or not self.total:
            return
        keep = min(first.done, self.total)
        for c in self.chunks[1:]:
            for _ in range(10):
                try:
                    os.remove(self._chunk_file(c.index))
                    break
                except FileNotFoundError:
                    break
                except OSError:
                    time.sleep(0.3)
        self.chunks = [Chunk(0, 0, self.total - 1, done=keep)]
        self._supports_range = False
        self._range_lost = False
        self._rebuild_queue()
        self._save_state()
        set_status(self.did, status="downloading", speed=0)
        log(f"[{self.did}] fallback: conexao unica a partir de "
            f"{keep/1e6:.1f} MB")

    def _acquire_conns(self, want):
        """Wait until the global governor grants at least one connection.

        Before, a third simultaneous download could be granted 0 connections
        and then spin forever in the final rung with no worker at all.
        """
        while not self.stop_flag.is_set():
            grant = _governor.acquire(want)
            if grant > 0:
                return grant
            time.sleep(1.0)
        return 0

    def _adaptive_phase(self):
        # small files: no time for the ladder; use a solid fixed value
        if self.total and self.total < ADAPTIVE_MIN_SIZE:
            log(f"[{self.did}] small file ({self.total/1e9:.2f} GB): "
                f"fixed 16 connections")
            grant = self._acquire_conns(16)
            if not grant:
                return
            self._run_workers(min(grant, 16), final=True)
            _governor.release(grant)
            return
        level = 0
        prev_speed = None
        while not self.stop_flag.is_set():
            n = CONN_LADDER[level]
            grant = self._acquire_conns(max(n, GOV_MIN_PER_DL))
            if not grant:
                return
            workers = min(grant, n)
            log(f"[{self.did}] testing {workers} connections "
                f"(rung {level + 1}/{len(CONN_LADDER)})")
            speed = self._run_workers(workers)
            _governor.release(grant)
            if self.stop_flag.is_set() or self._range_lost:
                return
            if speed is None:
                break  # download finished during this rung
            log(f"[{self.did}] {workers} conns -> "
                f"{speed/1e6:.1f} MB/s sustentado")
            if prev_speed is None:
                if workers < CONN_LADDER[-1]:
                    level += 1              # first rung done; test the next
                    prev_speed = speed
                    continue
            else:
                gain = speed / max(prev_speed, 1)
                if gain >= CONN_GAIN and workers < CONN_LADDER[-1]:
                    level += 1          # climbing is paying off
                    prev_speed = speed
                    continue
                if gain < CONN_DROP:
                    # More connections made it slower. Go straight back to
                    # the level that was better and finish there. (The old
                    # code re-tested levels forever: 16 -> 32 -> 16 -> 32...)
                    level = max(0, level - 1)
            # current level is the sweet spot; run it to completion
            n = CONN_LADDER[level]
            log(f"[{self.did}] sweet spot: {n} connections")
            grant = self._acquire_conns(max(n, GOV_MIN_PER_DL))
            if not grant:
                return
            self._run_workers(min(grant, n), final=True)
            _governor.release(grant)
            break

    def _run_workers(self, n_workers, final=False):
        """Spawn n workers that pull blocks from the queue. Returns the
        sustained aggregate speed for this rung (None if finished)."""
        rung_stop = threading.Event()   # stops THIS rung without stopping
        threads = []                    # the whole download
        for w in range(n_workers):
            t = threading.Thread(target=self._worker, args=(rung_stop,),
                                 daemon=True,
                                 name=f"dl-{self.did}-w{w}")
            t.start()
            threads.append(t)
        self._active_conns = n_workers

        base_done = self._bytes_done()
        base_time = time.time()
        samples = []
        finished = False
        while not self.stop_flag.is_set():
            time.sleep(CONN_WINDOW)
            if self.stop_flag.is_set():
                break
            done = self._bytes_done()
            dt = max(time.time() - base_time, 1e-6)
            spd = (done - base_done) / dt
            samples.append(spd)
            # live status (speed smoothing handled by set_status consumer)
            smooth = spd
            parts_done = self._chunks_done()
            progress = dict(done_bytes=done, speed=0 if self.paused else smooth,
                            parts_done=parts_done, total=self.total or 0,
                            parts_detail=self._parts_detail())
            if not self.paused and spd > 0:
                progress["status"] = "downloading"
            set_status(self.did, **progress)
            if self._all_work_done() and not any(t.is_alive() for t in threads):
                finished = True
                break
            if self._range_lost:
                rung_stop.set()
                for t in threads:
                    t.join(timeout=RETRY_DELAY + 2.0)
                return None
            if not final and len(samples) >= CONN_ROUNDS:
                # Stop this rung before starting the next one. The old code
                # kept every old rung alive in the background, so 4+8+16+32
                # connections could all run at once (and the governor was
                # released while those threads were still downloading).
                rung_stop.set()
                for t in threads:
                    t.join(timeout=2.0)
                sustained = sorted(samples)[len(samples) // 2]  # median
                return sustained
        # final rung: wait for every worker to actually finish
        rung_stop.set()
        for t in threads:
            t.join()
        if finished:
            return None  # nothing left to download; caller must stop the ladder
        return None if final else (self._bytes_done() -
                                   base_done) / max(time.time() - base_time,
                                                    1e-6)

    def _all_work_done(self):
        with self._work_lock:
            return not self._work

    def _next_block(self):
        with self._work_lock:
            if self._work:
                return self._work.pop(0)
        return None

    def _worker(self, rung_stop=None):
        while not self.stop_flag.is_set() and \
                not (rung_stop and rung_stop.is_set()):
            self._pause_event.wait()
            if self.stop_flag.is_set():
                return
            idx = self._next_block()
            if idx is None:
                return  # queue empty: other workers finish their own blocks
            c = self.chunks[idx]
            self._download_block(c, rung_stop)
            # This rung was stopped mid-block: put the block back so the
            # next rung finishes it from the exact byte saved on disk.
            if rung_stop and rung_stop.is_set() and not c.complete:
                with self._work_lock:
                    if idx not in self._work:
                        self._work.insert(0, idx)

    def _download_block(self, c, rung_stop=None):
        part = self._chunk_file(c.index)
        fails = 0
        while not self.stop_flag.is_set() and not c.complete and \
                not (rung_stop and rung_stop.is_set()):
            self._pause_event.wait()
            if self.stop_flag.is_set():
                return
            if rung_stop and rung_stop.is_set():
                return
            # offset sempre do tamanho REAL em disco: se o processo caiu
            # entre a escrita no arquivo e o save do done, confiar em
            # c.done duplicaria bytes no append (corrupcao silenciosa)
            cur = os.path.getsize(part) if os.path.exists(part) else 0
            if cur > c.size:
                # arquivo maior que o bloco (append duplicado de uma sessao
                # anterior): inutiliza e recomeca o bloco do zero
                log(f"[{self.did}] block {c.index} oversized "
                    f"({cur:,} > {c.size:,}); restarting block")
                with open(part, "wb"):
                    pass
                cur = 0
            if cur != c.done:
                c.done = cur
                self._maybe_save(force=True)
            try:
                req = _make_request(self.url, _headers_dict(
                    self.headers,
                    range_start=c.start + cur,
                    range_end=c.end,
                    validator=self._validator if cur else None))
                with urllib.request.urlopen(req, timeout=60) as r:
                    self._validate_range(r, c.start + cur, c.end)
                    with open(part, "ab", buffering=CHUNK_SIZE) as f:
                        while not self.stop_flag.is_set():
                            if rung_stop and rung_stop.is_set():
                                break
                            if not self._pause_event.wait(timeout=1.0):
                                continue
                            buf = r.read(min(CHUNK_SIZE, c.remaining))
                            if not buf:
                                break
                            f.write(buf)
                            c.done += len(buf)
                            self._maybe_save()
                if c.complete:
                    self._maybe_save(force=True)
                    return
                if rung_stop and rung_stop.is_set():
                    self._maybe_save(force=True)
                    return
                # stream ended early but block incomplete -> loop retries
            except _RangeIgnored:
                # The server started ignoring Range mid-download. Without
                # this the worker thread died and its block was never
                # retried, leaving the download stuck forever. Stop the
                # rung; run() will collapse to a single stream.
                if self.stop_flag.is_set():
                    return
                log(f"[{self.did}] servidor parou de aceitar Range "
                    f"(bloco {c.index}); voltando para conexao unica")
                self._range_lost = True
                if rung_stop:
                    rung_stop.set()
                return
            except urllib.error.HTTPError as e:
                if self.stop_flag.is_set():
                    return
                if rung_stop and rung_stop.is_set():
                    return
                fails += 1
                if e.code in (403, 410, 419, 429) and fails % 3 == 0:
                    fresh, _ = self._resolve_url()
                    if fresh and fresh != self.url:
                        self.url = fresh
                        self._save_state()
                        log(f"[{self.did}] URL refreshed after {e.code}")
                if not self.paused:
                    set_status(self.did, status="reconnecting")
                time.sleep(RETRY_DELAY)
            except _HTTP_ERRORS as e:
                if self.stop_flag.is_set():
                    return
                if rung_stop and rung_stop.is_set():
                    return
                fails += 1
                if not self.paused:
                    set_status(self.did, status="reconnecting")
                log(f"[{self.did}] block {c.index} dropped ({e!r}); "
                    f"resuming em {RETRY_DELAY:.0f}s de {c.done:,} bytes")
                time.sleep(RETRY_DELAY)

    # ---------- strict range validation ----------

    def _validate_range(self, resp, want_start, want_end):
        """Raise if the response is not a valid partial content for the
        requested range."""
        code = resp.getcode()
        if code == 200 and want_start:
            raise _RangeIgnored()
        if code == 206:
            cr = resp.headers.get("Content-Range", "")
            m = re.match(r"bytes\s+(\d+)-(\d+)/(\d+|\*)", cr)
            if not m:
                raise OSError(f"206 sem Content-Range valido: {cr!r}")
            got_start, got_end, total = m.groups()
            if int(got_start) != want_start:
                raise OSError(f"Content-Range fora de sincronia: pedi "
                              f"{want_start}, veio {got_start}")
            if want_end is not None and int(got_end) != want_end:
                raise OSError(f"Content-Range fim errado: pedi "
                              f"{want_end}, veio {got_end}")
            if total != "*" and self.total is None:
                self.total = int(total)

    # ---------- final assembly ----------

    def _assemble_loop(self):
        while not self.stop_flag.is_set():
            try:
                if self._assemble():
                    break
                # blocks not ready yet (a worker may still be retrying);
                # wait and re-check
                time.sleep(2.0)
            except _HTTP_ERRORS as e:
                log(f"[{self.did}] assemble failed ({e!r}); tentando "
                    f"de novo em {RETRY_DELAY:.0f}s")
                time.sleep(RETRY_DELAY)

    def _assemble(self):
        """Try to assemble; return True when the final file is ready."""
        with self.assemble_lock:
            if self.cancelled or self.stop_flag.is_set():
                return False
            if os.path.exists(self.final_path):
                return True
            for c in self.chunks:
                p = self._chunk_file(c.index)
                actual = os.path.getsize(p) if os.path.exists(p) else -1
                if actual != c.size:
                    log(f"[{self.did}] block {c.index} incomplete "
                        f"({actual:,}/{c.size:,})")
                    return False

            # All blocks are byte-complete: from here on the download bar is
            # full and a second bar reports the merge/assembly progress.
            total_bytes = sum(c.size for c in self.chunks) or (self.total or 0)
            set_status(self.did, status="finalizing", speed=0,
                       done_bytes=total_bytes, total=total_bytes,
                       parts_total=len(self.chunks),
                       parts_done=len(self.chunks),
                       assemble_percent=0)
            log(f"[{self.did}] assembling {len(self.chunks)} blocks "
                f"({total_bytes/1e9:.2f} GB)")

            tmp = self.final_path + ".minidm.tmp"
            if len(self.chunks) == 1:
                # No merge needed. Keep the part in place until the final rename.
                tmp = self._chunk_file(0)
            else:
                # 4MB buffer measured fastest; keep ONE fsync for durability
                written = 0
                last_report = 0
                report_step = max(8 << 20, total_bytes // 100)  # ~1% updates
                with open(tmp, "wb", buffering=4 << 20) as out:
                    for c in self.chunks:
                        if self.cancelled or self.stop_flag.is_set():
                            break
                        with open(self._chunk_file(c.index), "rb", buffering=4 << 20) as f:
                            while not self.stop_flag.is_set():
                                b = f.read(4 << 20)
                                if not b:
                                    break
                                out.write(b)
                                written += len(b)
                                if written - last_report >= report_step:
                                    last_report = written
                                    percent = min(written / total_bytes * 100, 99.0)
                                    set_status(self.did, assemble_percent=percent)
                    out.flush()
                    if not (self.cancelled or self.stop_flag.is_set()):
                        os.fsync(out.fileno())
                if self.cancelled or self.stop_flag.is_set():
                    try:
                        os.remove(tmp)
                    except OSError:
                        pass
                    return False
                if written != total_bytes:
                    raise OSError(f"Assembled {written} of {total_bytes} bytes")
            # Serialize the final rename with cancellation, without blocking
            # cancellation while the parts are copied.
            with self._save_lock:
                if self.stop_flag.is_set():
                    return False
                os.replace(tmp, self.final_path)
                self._completed = True
            size = total_bytes
            set_status(self.did, status="completed", done_bytes=size,
                       total=size, speed=0,
                       parts_total=len(self.chunks),
                       parts_done=len(self.chunks), percent=100.0,
                       assemble_percent=100.0, parts_detail=[])
            if len(self.chunks) > 1:
                for c in self.chunks:
                    try:
                        os.remove(self._chunk_file(c.index))
                    except OSError:
                        pass
            log(f"[{self.did}] COMPLETED: {self.final_path} "
                f"({size/1e9:.2f} GB)")
            if self.state_path:
                try:
                    os.remove(self.state_path)
                except OSError:
                    pass
            return True

    # ---------- pause / resume / cancel ----------

    def stop(self):
        self.stop_flag.set()

    def pause(self):
        if self.paused:
            return
        self.paused = True
        self._pause_event.clear()
        set_status(self.did, status="paused", speed=0)
        log(f"[{self.did}] paused")

    def resume(self):
        if not self.paused:
            return
        self.paused = False
        self._pause_event.set()
        set_status(self.did, status="downloading")
        log(f"[{self.did}] resumed")

    def cancel(self, remove_files=True):
        # Set this BEFORE stopping: a worker finishing at the same time must
        # not be able to re-save the state file after the cleanup deletes it.
        with self._save_lock:
            if self._completed:
                return
            self.cancelled = True
            self.stop_flag.set()
        self.paused = False
        self._pause_event.set()
        set_status(self.did, status="cancelled", speed=0)
        log(f"[{self.did}] cancelled")
        if remove_files:
            self._cleanup_started = True
            threading.Thread(target=self._cleanup, daemon=True).start()
        else:
            self._release_claim()

    def _cleanup(self):
        # Delete the state JSON FIRST (immediately, not after a 2s sleep),
        # so even if a part file is still locked the canceled download can
        # never be auto-resumed on the next launch.
        paths = []
        if self.state_path:
            paths += [self.state_path, self.state_path + ".tmp"]
        if self.final_path:
            paths.append(self.final_path + ".minidm.tmp")
        for c in self.chunks:
            paths.append(self._chunk_file(c.index))

        def _try_remove(p):
            try:
                os.remove(p)
                return True
            except FileNotFoundError:
                return True
            except OSError:
                return False

        remaining = [p for p in dict.fromkeys(paths) if os.path.exists(p)]
        deadline = time.time() + 60.0
        while remaining and time.time() < deadline:
            remaining = [p for p in remaining if not _try_remove(p)]
            if remaining:
                time.sleep(0.5)

        if remaining:
            log(f"[{self.did}] cleanup: {len(remaining)} arquivo(s) ainda "
                f"em uso: {', '.join(os.path.basename(p) for p in remaining[:4])}")
        else:
            log(f"[{self.did}] files removed")

        try:
            m = _app_module()
            with m._lock:
                m._status.pop(self.did, None)
        except Exception:
            with _lock:
                _status.pop(self.did, None)
        self._release_claim()


# helpers that must exist at module scope (used by Download)
class _RedirectCaught(Exception):
    def __init__(self, url):
        self.url = url


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise _RedirectCaught(newurl)


# fallback status store (when app is not importable); normally engine
# delegates to the running app's set_status so the GUI sees everything
_lock = threading.Lock()
_status = {}


def _app_module():
    """The running app is __main__ when launched as a script; a second
    `import app` would create a duplicate module with its own _status."""
    import __main__ as _m
    if hasattr(_m, "set_status") and hasattr(_m, "_status"):
        return _m
    import app as _app
    return _app


def set_status(did, **kw):
    try:
        _app_module().set_status(did, **kw)
        return
    except Exception:
        pass
    with _lock:
        _status.setdefault(did, {}).update(kw)
