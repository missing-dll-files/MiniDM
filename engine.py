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

import disk_pacing

try:
    import pycurl  # optional fast transport
    _HAVE_PYCURL = True
except ImportError:
    _HAVE_PYCURL = False

if os.name == "nt":
    import ctypes

    _THREAD_MODE_BACKGROUND_BEGIN = 0x10000
    _THREAD_MODE_BACKGROUND_END = 0x20000
    _kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    _kernel32.GetCurrentThread.restype = ctypes.c_void_p
    _kernel32.SetThreadPriority.argtypes = (ctypes.c_void_p, ctypes.c_int)
    _kernel32.SetThreadPriority.restype = ctypes.c_int

_HTTP_ERRORS = (urllib.error.URLError, ConnectionError, TimeoutError,
                OSError, http.client.HTTPException)

# ================= tuning constants =================

CHUNK_SIZE = 1 << 20            # limit per-connection write bursts
BLOCK_SIZE = 64 << 20           # 64 MB dynamic blocks
MIN_BLOCK = 16 << 20            # tail blocks may shrink to this
RETRY_DELAY = 5.0               # seg entre retentativas
PROBE_TIMEOUT = 30
STATE_SAVE_EVERY = 8.0          # persist chunk progress at most every 8s

# adaptive connection ladder
CONN_LADDER = (1, 2, 4, 8)
CONN_WINDOW = 1.0               # seconds per speed sample
CONN_ROUNDS = 3                 # samples per rung after a settling window
CONN_GAIN = 1.10
CONN_RECHECK = 45.0

# global concurrency governor
GOV_MAX_TOTAL_CONNS = 16        # shared cap across multipart downloads

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")


def _run_in_background(target, *args):
    if os.name != "nt":
        return target(*args)
    thread = _kernel32.GetCurrentThread()
    background = _kernel32.SetThreadPriority(thread, _THREAD_MODE_BACKGROUND_BEGIN)
    try:
        return target(*args)
    finally:
        if background:
            _kernel32.SetThreadPriority(thread, _THREAD_MODE_BACKGROUND_END)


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


class _RemoteChanged(Exception):
    """Saved bytes and the current response refer to different representations."""


def _response_validator(headers):
    etag = headers.get("ETag")
    return etag if etag and not etag.startswith("W/") else headers.get("Last-Modified")


def _write_bytes(file, data):
    if file.write(data) != len(data):
        raise OSError("escrita incompleta no disco")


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


def unique_path(path, reserved=()):
    if _norm_path(path) not in reserved and not os.path.exists(path):
        return path
    base, ext = os.path.splitext(path)
    for i in range(1, 1000):
        p = f"{base} ({i}){ext}"
        if _norm_path(p) not in reserved and not os.path.exists(p):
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


class ConnectionTuner:
    """Compare sustained speeds, preferring fewer connections when close."""

    def __init__(self):
        self.target = 2
        self._probes = []
        self._best = None
        self._retry_at = 0.0
        self.reset_window()

    def reset_window(self):
        self._speeds = []
        self._settling = True

    def observe(self, now, speed, active, congested, time_left):
        if congested:
            level = CONN_LADDER.index(self.target)
            self.target = CONN_LADDER[max(0, level - 1)]
            self._probes.clear()
            self._best = None
            self._retry_at = now
            self.reset_window()
            return
        if active != self.target or speed <= 0:
            self.reset_window()
            return
        # Skip benchmarks when the file is likely to finish before a fair
        # comparison, but don't abandon a comparison that's already begun.
        if not self._probes and self._best is None:
            if now < self._retry_at or time_left < 2 * (CONN_ROUNDS + 1) * CONN_WINDOW:
                return
            level = CONN_LADDER.index(self.target)
            self._probes = list(CONN_LADDER[max(0, level - 1):level])
            self._probes.extend(CONN_LADDER[level + 1:])
            self.reset_window()
        if self._settling:
            self._settling = False
            return
        self._speeds.append(speed)
        if len(self._speeds) < CONN_ROUNDS:
            return
        self._finish_window(now)

    def _finish_window(self, now):
        speed = sorted(self._speeds)[CONN_ROUNDS // 2]
        if self._best is None:
            self._best = (self.target, speed)
        else:
            best_workers, best_speed = self._best
            if self.target < best_workers:
                if speed >= best_speed * 0.95:
                    self._best = (self.target, speed)
            elif speed > best_speed * CONN_GAIN:
                self._best = (self.target, speed)
            else:
                self._probes.clear()
        if self._probes:
            self.target = self._probes.pop(0)
        else:
            self.target = self._best[0]
            self._best = None
            self._retry_at = now + CONN_RECHECK
        self.reset_window()


# ================= state-file claim registry =================
# A paused/interrupted download must never be "adopted" by another download
# that happens to start while its state JSON is still on disk.

_claims_lock = threading.Lock()
_claimed_states = set()
_destination_lock = threading.Lock()
_destinations = {}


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
    - Connection count starts at 2 and adapts to measured throughput and
      storage pressure without restarting the whole worker pool.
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
        self.state_path = None
        self.stop_flag = threading.Event()
        self._pause_event = threading.Event()
        self._pause_event.set()
        self.paused = False
        self.cancelled = False
        self.assemble_lock = threading.Lock()
        self.thread = threading.Thread(target=_run_in_background,
                                        args=(self.run,), daemon=True,
                                        name=f"dl-{did}")

        self._validator = None      # ETag or Last-Modified for If-Range
        self._pacer = None
        self._worker_error = None
        self._supports_range = False
        self._work = None           # queue of pending chunk indices
        self._work_lock = threading.Lock()
        self._save_lock = threading.Lock()
        self._completed = False
        self._last_save = 0.0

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
                validator = _response_validator(hdrs)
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
            validator = validator or _response_validator(hdrs)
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

            if self.stop_flag.is_set():
                return
            self._prepare_files(cd_name, total, validator)
            if self.stop_flag.is_set():
                return

            self._pacer = disk_pacing.for_path(self.final_path)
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
            self._save_state()
            self._pause_event.wait()
            self._assemble_loop()
        except Exception:
            if not self.cancelled:
                set_status(self.did, status="error")
                log(f"[{self.did}] ERRO:\n{traceback.format_exc()}")
        finally:
            if not self._cleanup_started:
                self._release_files()

    def _prepare_files(self, cd_name, total, validator):
        # Claim saved state and reserve the output name as one operation.
        # Otherwise simultaneous downloads of the same filename can append
        # unrelated bytes to the very same .part files.
        with _destination_lock:
            if self.stop_flag.is_set():
                return
            pending = (self._load_pending(self._resume_path)
                       if self._resume_path else self._find_pending(cd_name))
            if pending:
                if _norm_path(pending["file"]) in _destinations:
                    raise OSError("outro download ja esta usando esse destino")
                self.final_path = pending["file"]
                self.state_path = pending["_path"]
                _destinations[_norm_path(self.final_path)] = self
                saved_total = self._state_total(pending)
                saved_validator = pending.get("validator")
                self._load_chunks(pending)
                if ((total is not None and saved_total is not None and total != saved_total)
                        or (validator and saved_validator and validator != saved_validator)):
                    raise _RemoteChanged("o arquivo remoto mudou desde o download anterior")
                self._validator = saved_validator or validator
            else:
                if self._resume_path:
                    raise OSError("estado salvo indisponivel para retomada")
                if total is None:
                    raise OSError("nao foi possivel descobrir o tamanho do arquivo")
                filename = safe_name(cd_name or os.path.basename(urlparse(self.url).path))
                if not os.path.splitext(filename)[1]:
                    filename += ".bin"
                reserved = set(_destinations)
                for entry in os.listdir(self.download_dir):
                    match = re.fullmatch(r"(.+?)(?:\.c\d+\.part|\.minidm\.tmp)", entry, re.I)
                    if match:
                        reserved.add(_norm_path(os.path.join(self.download_dir, match[1])))
                self.final_path = unique_path(os.path.join(self.download_dir, filename), reserved)
                _destinations[_norm_path(self.final_path)] = self
                self.state_path = os.path.join(self.state_dir, f"{self.did}.json")
                if not _claim_state(self.state_path):
                    raise OSError("outro download ja esta usando esse estado")
                self._claimed_path = self.state_path
                self._plan_chunks()
            self._save_state()

    def _release_files(self):
        with _destination_lock:
            self._release_claim()
            if self.final_path and _destinations.get(_norm_path(self.final_path)) is self:
                del _destinations[_norm_path(self.final_path)]

    # ---------- dynamic block planning ----------

    def _plan_chunks(self):
        total = self.total or 0
        if not self._supports_range or not total:
            self.chunks = [Chunk(0, 0, total - 1)]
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
            with _claims_lock:
                if _norm_path(path) in _claimed_states:
                    continue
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

    def _save_state(self, periodic=False):
        # A canceled download must never recreate its state JSON behind the
        # cleanup thread's back (that is what made canceled files resurrect
        # on the next launch).
        if self.cancelled or not self.state_path:
            return
        if periodic and time.monotonic() - self._last_save < STATE_SAVE_EVERY:
            return
        with self._save_lock:
            if self.cancelled:
                return
            if periodic and time.monotonic() - self._last_save < STATE_SAVE_EVERY:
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
                        "validator": self._validator,
                    }, f)
                    f.flush()
                os.replace(tmp_path, self.state_path)
                self._last_save = time.monotonic()
            except OSError:
                try:
                    os.remove(tmp_path)
                except OSError:
                    pass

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
                cur = os.path.getsize(part) if os.path.exists(part) else 0
                c.done = cur
                if self.total is not None and cur >= self.total:
                    if cur == self.total:
                        with open(part, "ab"):
                            pass
                        break
                    with open(part, "wb"):
                        pass
                    cur = c.done = last_done = 0
                req = _make_request(self.url, _headers_dict(
                    self.headers, range_start=cur,
                    validator=self._validator))
                with urllib.request.urlopen(req, timeout=60) as r:
                    if r.getcode() == 206:
                        self._validate_range(r, cur, None)
                    elif r.getcode() == 200:
                        self._check_validator(r)
                        size = r.headers.get("Content-Length", "")
                        if size.isdigit() and self.total is not None and int(size) != self.total:
                            raise _RemoteChanged("tamanho da resposta mudou")
                        if cur:
                            with open(part, "wb"):
                                pass
                            cur = c.done = last_done = 0
                    with open(part, "ab", buffering=0) as f:
                        while not self.stop_flag.is_set():
                            if not self._pause_event.wait(timeout=1.0):
                                continue
                            buf = r.read(CHUNK_SIZE)
                            if not buf:
                                break
                            if self.total is not None and cur + len(buf) > self.total:
                                raise _RemoteChanged("resposta maior que o tamanho esperado")
                            if not self._pacer.allow(len(buf), self.stop_flag):
                                return
                            _write_bytes(f, buf)
                            cur += len(buf)
                            c.done = cur
                            self._save_state(periodic=True)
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
                if self.total is None:
                    self.total = cur
                    c.end = cur - 1
                if cur == self.total:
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
                self.stop_flag.wait(RETRY_DELAY)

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

    def _adaptive_phase(self):
        tuner = ConnectionTuner()
        workers = []
        base_done = self._bytes_done()
        base_time = time.monotonic()
        total = self.total or sum(c.size for c in self.chunks)
        try:
            while not (self.stop_flag.is_set() or self._range_lost):
                self._resize_workers(workers, tuner.target)
                if self._worker_error:
                    raise self._worker_error
                if not workers and self._all_work_done():
                    break
                if self.stop_flag.wait(CONN_WINDOW) or self._range_lost:
                    break
                done = self._bytes_done()
                now = time.monotonic()
                speed = max(0, done - base_done) / max(now - base_time, 1e-6)
                base_done, base_time = done, now
                progress = dict(done_bytes=done, speed=0 if self.paused else speed,
                                parts_done=self._chunks_done(), total=total,
                                parts_detail=self._parts_detail())
                if not self.paused and speed > 0:
                    progress["status"] = "downloading"
                set_status(self.did, **progress)
                if self.paused or self._all_work_done():
                    tuner.reset_window()
                    continue
                congested = self._pacer.congested()
                active = sum(thread.is_alive() for thread, _ in workers)
                old_target = tuner.target
                tuner.observe(now, speed, active, congested, (total - done) / max(speed, 1))
                if tuner.target != old_target:
                    reason = "pressao no disco" if congested else "ajuste de velocidade"
                    log(f"[{self.did}] {old_target} -> {tuner.target} conexoes "
                        f"({reason}, {speed / (1 << 20):.1f} MiB/s)")
        finally:
            for _, retire in workers:
                retire.set()
            for thread, _ in workers:
                thread.join()
        if self._worker_error and not self.stop_flag.is_set():
            raise self._worker_error

    def _resize_workers(self, workers, target):
        workers[:] = [(thread, retire) for thread, retire in workers if thread.is_alive()]
        active = [retire for _, retire in workers if not retire.is_set()]
        for retire in active[target:]:
            retire.set()
        while (len(workers) < target and not self.paused and not self._range_lost
               and not self.stop_flag.is_set() and not self._all_work_done()):
            if not _governor.acquire(1):
                break
            retire = threading.Event()
            thread = threading.Thread(target=_run_in_background, daemon=True,
                                      args=(self._worker_slot, retire), name=f"dl-{self.did}-worker")
            try:
                thread.start()
            except Exception:
                _governor.release(1)
                raise
            workers.append((thread, retire))

    def _worker_slot(self, retire):
        try:
            self._worker(retire)
        except Exception as error:
            self._worker_error = error
        finally:
            _governor.release(1)

    def _all_work_done(self):
        with self._work_lock:
            return not self._work

    def _next_block(self):
        with self._work_lock:
            if self._work:
                return self._work.pop(0)
        return None

    def _wait_for_worker(self, rung_stop):
        while not (self.stop_flag.is_set() or rung_stop.is_set()):
            if self._pause_event.wait(timeout=0.25):
                return not (self.stop_flag.is_set() or rung_stop.is_set())
        return False

    def _worker(self, rung_stop):
        while self._wait_for_worker(rung_stop):
            idx = self._next_block()
            if idx is None:
                return  # queue empty: other workers finish their own blocks
            c = self.chunks[idx]
            self._download_block(c, rung_stop)
            # This rung was stopped mid-block: put the block back so the
            # next rung finishes it from the exact byte saved on disk.
            if rung_stop.is_set() and not c.complete:
                with self._work_lock:
                    if idx not in self._work:
                        self._work.insert(0, idx)

    def _download_block(self, c, rung_stop):
        part = self._chunk_file(c.index)
        fails = 0
        while not c.complete and self._wait_for_worker(rung_stop):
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
            c.done = cur
            if c.complete:
                return
            try:
                req = _make_request(self.url, _headers_dict(
                    self.headers,
                    range_start=c.start + cur,
                    range_end=c.end,
                    validator=self._validator))
                with urllib.request.urlopen(req, timeout=60) as r:
                    self._validate_range(r, c.start + cur, c.end)
                    with open(part, "ab", buffering=0) as f:
                        while c.remaining and self._wait_for_worker(rung_stop):
                            buf = r.read(min(CHUNK_SIZE, c.remaining))
                            if not buf:
                                break
                            if not self._pacer.allow(len(buf), self.stop_flag, rung_stop):
                                return
                            _write_bytes(f, buf)
                            c.done += len(buf)
                            self._save_state(periodic=True)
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
                rung_stop.set()
                return
            except urllib.error.HTTPError as e:
                if self.stop_flag.is_set():
                    return
                if rung_stop.is_set():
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
                rung_stop.wait(RETRY_DELAY)
            except _HTTP_ERRORS as e:
                if self.stop_flag.is_set():
                    return
                if rung_stop.is_set():
                    return
                fails += 1
                if not self.paused:
                    set_status(self.did, status="reconnecting")
                log(f"[{self.did}] block {c.index} dropped ({e!r}); "
                    f"resuming em {RETRY_DELAY:.0f}s de {c.done:,} bytes")
                rung_stop.wait(RETRY_DELAY)

    # ---------- strict range validation ----------

    def _check_validator(self, resp):
        if self._validator:
            header = "ETag" if self._validator.startswith('"') else "Last-Modified"
            validator = resp.headers.get(header)
            if validator and validator != self._validator:
                raise _RemoteChanged("o servidor retornou outra versao do arquivo")

    def _validate_range(self, resp, want_start, want_end):
        """Raise if the response is not a valid partial content for the
        requested range."""
        code = resp.getcode()
        self._check_validator(resp)
        if code == 200 and (want_start or want_end is not None):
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
            if total != "*":
                if self.total is not None and self.total != int(total):
                    raise _RemoteChanged("tamanho da resposta parcial mudou")
                if self.total is None:
                    self.total = int(total)

    # ---------- final assembly ----------

    def _assemble_loop(self):
        while not self.stop_flag.is_set():
            try:
                if self._assemble():
                    break
                # blocks not ready yet (a worker may still be retrying);
                # wait and re-check
                self.stop_flag.wait(2.0)
            except _HTTP_ERRORS as e:
                log(f"[{self.did}] assemble failed ({e!r}); tentando "
                    f"de novo em {RETRY_DELAY:.0f}s")
                self.stop_flag.wait(RETRY_DELAY)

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
                with open(tmp, "r+b") as part:
                    os.fsync(part.fileno())
            else:
                written = 0
                last_report = 0
                report_step = max(8 << 20, total_bytes // 100)  # ~1% updates
                with open(tmp, "wb", buffering=0) as out:
                    for c in self.chunks:
                        if self.stop_flag.is_set():
                            break
                        remaining = c.size
                        with open(self._chunk_file(c.index), "rb", buffering=0) as f:
                            while remaining and not self.stop_flag.is_set():
                                self._pause_event.wait()
                                size = min(CHUNK_SIZE, remaining)
                                if not self._pacer.allow(2 * size, self.stop_flag):
                                    break
                                data = f.read(size)
                                if len(data) != size:
                                    raise OSError(f"bloco {c.index} mudou durante a montagem")
                                _write_bytes(out, data)
                                remaining -= size
                                written += size
                                if written - last_report >= report_step:
                                    last_report = written
                                    percent = min(written / total_bytes * 100, 99.0)
                                    set_status(self.did, assemble_percent=percent)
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
        self._pause_event.set()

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
            if self._completed or self.cancelled:
                return
            self._cleanup_started = remove_files
            self.cancelled = True
            self.stop_flag.set()
        self.paused = False
        self._pause_event.set()
        set_status(self.did, status="cancelled", speed=0)
        log(f"[{self.did}] cancelled")
        if remove_files:
            threading.Thread(target=self._cleanup, daemon=True).start()

    def _cleanup(self):
        # Delete the state JSON FIRST (immediately, not after a 2s sleep),
        # so even if a part file is still locked the canceled download can
        # never be auto-resumed on the next launch.
        with _destination_lock:
            can_remove = True
            if self.final_path:
                key = _norm_path(self.final_path)
                owner = _destinations.setdefault(key, self)
                can_remove = owner is self
        paths = []
        if can_remove and self.state_path:
            paths += [self.state_path, self.state_path + ".tmp"]

        def _try_remove(p):
            try:
                os.remove(p)
                return True
            except FileNotFoundError:
                return True
            except OSError:
                return False

        for path in paths:
            _try_remove(path)
        # Workers may still hold open part files or be finishing a read.
        # Wait before enumerating them so cancellation cannot leave new parts.
        if self.thread.is_alive():
            self.thread.join()
        if can_remove and self.state_path:
            paths += [self.state_path, self.state_path + ".tmp"]
        if can_remove and self.final_path:
            paths.append(self.final_path + ".minidm.tmp")
            paths.extend(self._chunk_file(c.index) for c in self.chunks)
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
        self._release_files()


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
