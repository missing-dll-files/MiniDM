"""
MiniDM - Mini Download Manager
Modern dark GUI + local server for the Chrome extension.
Large downloads in parallel multi-parts, with per-part resume.

Start with:  start_minidm.bat  (or pythonw app.py)
"""

import json
import os
import re
import subprocess
import threading
import time
import tkinter as tk
from tkinter import ttk
import traceback
import urllib.error
import urllib.request
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlparse

# ================= configuracao =================

PORT = 8642
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DOWNLOAD_DIR = os.path.join(os.path.expanduser("~"), "Downloads")
LOG_DIR = os.path.join(BASE_DIR, "logs")
STATE_DIR = os.path.join(BASE_DIR, "state")
CHUNK_SIZE = 1 << 20            # 1 MB por leitura
MAX_PARTS = 16                  # parallel parts per file (HTTP cap per server)
MIN_BYTES_PER_PART = 64 * 1024 * 1024
RETRY_DELAY = 5.0               # seg entre retentativas
UI_INTERVAL = 0.5               # atualizacao da GUI / status
FLUSH_EVERY = 16 << 20          # fsync every 16 MB per part (integrity)
TMP_SUFFIX = ".minidm.tmp"      # final file assembled as tmp before renaming
for d in (DOWNLOAD_DIR, LOG_DIR, STATE_DIR):
    os.makedirs(d, exist_ok=True)

_lock = threading.Lock()
_status = {}  # did -> dict


def log(msg):
    line = f"[{datetime.now().strftime('%H:%M:%S')}] {msg}"
    with _lock:
        print(line, flush=True)
    try:
        with open(os.path.join(LOG_DIR, "minidm.log"), "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except OSError:
        pass


def set_status(did, **kw):
    with _lock:
        _status.setdefault(did, {}).update(kw)


def get_status():
    with _lock:
        snap = {k: dict(v) for k, v in _status.items()}
    for s in snap.values():
        done, total = s.get("done_bytes", 0), s.get("total", 0)
        s["percent"] = round(done / total * 100, 2) if total else None
        s["speed_mbps"] = round(s.get("speed", 0) / 1e6, 2)
    return snap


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


def build_request(url, headers=None, range_start=None, range_end=None):
    h = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        "Accept": "*/*",
        "Accept-Encoding": "identity",
    }
    if headers:
        h.update({k: v for k, v in headers.items() if k not in ("Accept-Encoding",)})
    if range_start is not None:
        h["Range"] = f"bytes={range_start}-{range_end if range_end is not None else ''}"
    return urllib.request.Request(url, headers=h)


def parse_filename(cd):
    m = re.search(r"filename\*=(?:UTF-8''|utf-8'')([^;]+)", cd or "")
    if m:
        return unquote(m.group(1).strip('" '))
    m = re.search(r'filename="?([^";]+)"?', cd or "")
    return m.group(1).strip() if m else None


class _RedirectCaught(Exception):
    def __init__(self, url):
        self.url = url


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise _RedirectCaught(newurl)


import http.client  # noqa: E402
_HTTP_ERRORS = (urllib.error.URLError, ConnectionError, TimeoutError,
                OSError, http.client.HTTPException)

# ================= multi-part downloader =================

class Download:
    def __init__(self, did, url, headers=None):
        self.did = did
        self.url = url
        self.headers = headers or {}
        self.final_path = None
        self.total = None
        self.ranges = []            # [(start, end)] per part
        self.state_path = os.path.join(STATE_DIR, f"{did}.json")
        self.stop_flag = threading.Event()
        self._pause_event = threading.Event()
        self._pause_event.set()   # set = running; clear = paused
        self.paused = False
        self.cancelled = False
        self.assemble_lock = threading.Lock()
        self.thread = threading.Thread(target=self.run, daemon=True, name=f"dl-{did}")

    # ---------- probing ----------

    def _final_url(self):
        try:
            req = build_request(self.url, self.headers, range_start=0, range_end=0)
            opener = urllib.request.build_opener(_NoRedirect())
            with opener.open(req, timeout=30) as r:
                return r.geturl()
        except _RedirectCaught as e:
            return e.url
        except _HTTP_ERRORS:
            return self.url

    def _probe(self):
        """Retorna (total, suporta_range, filename)."""
        filename, supports_range = None, False
        try:
            req = build_request(self.url, self.headers, range_start=0, range_end=0)
            with urllib.request.urlopen(req, timeout=30) as r:
                filename = parse_filename(r.headers.get("Content-Disposition", ""))
                if r.getcode() == 206:
                    m = re.match(r"bytes\s+\d+-\d+/(\d+)", r.headers.get("Content-Range", ""))
                    if m:
                        return int(m.group(1)), True, filename
        except _HTTP_ERRORS:
            pass
        try:
            req = build_request(self.url, self.headers)
            with urllib.request.urlopen(req, timeout=30) as r:
                filename = filename or parse_filename(r.headers.get("Content-Disposition", ""))
                size = r.headers.get("Content-Length", "")
                return (int(size) if size.isdigit() else None), False, filename
        except _HTTP_ERRORS:
            raise

    # ---------- main cycle ----------

    def run(self):
        try:
            self.url = self._final_url()

            # resume across restarts: previous state with same URL
            # (done BEFORE probing: URL may have expired, but saved parts
            #  are what matters; if the URL no longer answers,
            #  we still try with what we have)
            pending = self._find_pending()
            total, supports_range, cd_name = None, False, None
            try:
                total, supports_range, cd_name = self._probe()
                self.total = total
            except _HTTP_ERRORS as e:
                log(f"[{self.did}] probe failed ({e!r}); "
                    f"{'resuming saved state' if pending else 'no size info'}")
                if not pending:
                    raise

            if pending:
                self.final_path = pending["file"]
                self.ranges = [tuple(r) for r in pending["ranges"]]
                self.state_path = pending["_path"]
                # re-save with current final URL (refreshed tokens if any)
                self._save_state()
                log(f"[{self.did}] resuming: {os.path.basename(self.final_path)} "
                    f"({self._parts_done()}/{len(self.ranges)} parts)")
            else:
                filename = safe_name(cd_name or os.path.basename(urlparse(self.url).path))
                if not os.path.splitext(filename)[1]:
                    filename += ".bin"
                self.final_path = unique_path(os.path.join(DOWNLOAD_DIR, filename))
                self.ranges = self._plan_ranges(total, supports_range)
                self._save_state()

            n_parts = len(self.ranges)
            real_total = self.total or sum(
                (e - s + 1) for s, e in self.ranges if e is not None) or 0
            set_status(self.did, url=self.url, file=self.final_path,
                       total=real_total,
                       status="downloading",
                       parts_total=n_parts, parts_done=self._parts_done(),
                       done_bytes=self._bytes_done(), speed=0)
            log(f"[{self.did}] {os.path.basename(self.final_path)} "
                f"({(self.total or 0)/1e9:.2f} GB, {n_parts} parts, "
                f"range={'sim' if supports_range else 'nao'})")

            threads = []
            for i, (start, end) in enumerate(self.ranges):
                t = threading.Thread(target=self._chunk_worker, args=(i, start, end),
                                     daemon=True, name=f"dl-{self.did}-p{i}")
                t.start()
                threads.append(t)

            # monitor: updates status (overall + per part) and waits for all parts
            last_done, last_time = self._bytes_done(), time.time()
            while not self.stop_flag.is_set():
                time.sleep(UI_INTERVAL)
                done = self._bytes_done()
                now = time.time()
                dt = max(now - last_time, 1e-6)
                speed = (done - last_done) / dt
                # simple moving average so the bar does not jitter
                with _lock:
                    prev = _status.get(self.did, {}).get("speed", speed)
                speed = prev * 0.5 + speed * 0.5
                last_done, last_time = done, now
                parts_done = self._parts_done()
                set_status(self.did, done_bytes=done, speed=speed,
                           parts_done=parts_done, total=total or 0,
                           parts_detail=self._parts_detail(),
                           status="finalizing" if parts_done == n_parts else "downloading")
                if parts_done == n_parts and not any(t.is_alive() for t in threads):
                    break
            # (pause: monitor waits too)
            self._pause_event.wait()

            # wait for workers to actually finish (flush/file close)
            for t in threads:
                t.join(timeout=30)

            # assemble (with retry: missing part -> workers resume, then we assemble)
            while not self.stop_flag.is_set():
                try:
                    self._assemble()
                    break
                except _HTTP_ERRORS as e:
                    log(f"[{self.did}] assemble failed ({e!r}); tentando de novo em 5s")
                    time.sleep(RETRY_DELAY)
        except Exception:
            set_status(self.did, status="error")
            log(f"[{self.did}] ERRO:\n{traceback.format_exc()}")

    # ---------- state helpers ----------

    def _find_pending(self):
        try:
            files = os.listdir(STATE_DIR)
        except OSError:
            return None
        for fn in files:
            if not fn.endswith(".json"):
                continue
            try:
                with open(os.path.join(STATE_DIR, fn), encoding="utf-8") as f:
                    st = json.load(f)
                # same target file is enough (URL token may have changed);
                # guarda a URL salva pra usar se a atual falhar
                if st.get("file") and st.get("ranges"):
                    st["_path"] = os.path.join(STATE_DIR, fn)
                    return st
            except (OSError, json.JSONDecodeError, KeyError):
                continue
        return None

    def _plan_ranges(self, total, supports_range):
        if not supports_range or not total:
            return [(0, None)]  # single stream
        n = max(1, min(MAX_PARTS, total // MIN_BYTES_PER_PART))
        step = total // n
        ranges = []
        pos = 0
        for i in range(n):
            end = total - 1 if i == n - 1 else pos + step - 1
            ranges.append((pos, end))
            pos = end + 1
        return ranges

    def _chunk_file(self, i):
        return f"{self.final_path}.c{i}.part"

    def _chunk_done(self, i):
        start, end = self.ranges[i]
        if end is None:
            return False  # single stream: so o fim define
        expected = end - start + 1
        p = self._chunk_file(i)
        return os.path.exists(p) and os.path.getsize(p) >= expected

    def _parts_done(self):
        return sum(1 for i in range(len(self.ranges)) if self._chunk_done(i))

    def _bytes_done(self):
        n = 0
        for i in range(len(self.ranges)):
            p = self._chunk_file(i)
            if os.path.exists(p):
                n += os.path.getsize(p)
        return n

    def _parts_detail(self):
        """Per-part snapshot: bytes, size, individual speed."""
        now = time.time()
        if not hasattr(self, "_part_last"):
            self._part_last = {}  # i -> (time, bytes)
        out = []
        for i, (start, end) in enumerate(self.ranges):
            p = self._chunk_file(i)
            size = os.path.getsize(p) if os.path.exists(p) else 0
            expected = (end - start + 1) if end is not None else None
            prev = self._part_last.get(i)
            if prev and now - prev[0] > 0.2:
                spd = max(0, (size - prev[1]) / (now - prev[0]))
            elif prev:
                spd = prev[2] if len(prev) > 2 else 0
            else:
                spd = 0
            self._part_last[i] = (now, size, spd)
            complete = expected is not None and size >= expected
            out.append({
                "i": i,
                "done": size,
                "expected": expected,
                "speed": spd if not complete else 0,
                "complete": complete,
            })
        return out

    def _all_threads_dead(self, threads):
        return not any(t.is_alive() for t in threads)

    def _save_state(self):
        try:
            with open(self.state_path, "w", encoding="utf-8") as f:
                json.dump({"url": self.url, "file": self.final_path,
                           "ranges": [list(r) for r in self.ranges],
                           "headers": self.headers}, f)
        except OSError:
            pass

    # ---------- per-part worker ----------

    def _chunk_worker(self, i, start, end):
        part = self._chunk_file(i)
        fails = 0
        while not self.stop_flag.is_set():
            self._pause_event.wait()  # blocks while paused
            if self.stop_flag.is_set():
                return
            cur = os.path.getsize(part) if os.path.exists(part) else 0
            if end is not None and cur >= end - start + 1:
                return  # part complete
            try:
                self._chunk_stream(i, part, start, end, cur)
                if end is None:
                    return  # single stream terminou
            except urllib.error.HTTPError as e:
                if self.stop_flag.is_set():
                    return
                fails += 1
                # 403/410/419/429 = URL/token expirado (fonte gofile etc):
                # tenta re-resolver o redirect pra pegar token novo
                if e.code in (403, 410, 419, 429) and fails % 3 == 0:
                    fresh = self._final_url()
                    if fresh and fresh != self.url:
                        self.url = fresh
                        self._save_state()
                        log(f"[{self.did}] URL refreshed after {e.code}")
                set_status(self.did, status=f"part {i+1}: reconnecting "
                           f"({fails}x) em {int(RETRY_DELAY)}s")
                log(f"[{self.did}] part {i+1} dropped (HTTP {e.code}); resuming "
                    f"em {RETRY_DELAY:.0f}s de {cur:,} bytes")
                time.sleep(RETRY_DELAY)
            except _HTTP_ERRORS as e:
                if self.stop_flag.is_set():
                    return
                fails += 1
                set_status(self.did, status=f"part {i+1}: reconnecting "
                           f"({fails}x) em {int(RETRY_DELAY)}s")
                log(f"[{self.did}] part {i+1} dropped ({e!r}); resuming em {RETRY_DELAY:.0f}s "
                    f"de {cur:,} bytes")
                time.sleep(RETRY_DELAY)

    def _chunk_stream(self, i, part, start, end, cur):
        req = build_request(self.url, self.headers,
                            range_start=start + cur, range_end=end)
        with urllib.request.urlopen(req, timeout=60) as r:
            if cur and r.getcode() == 200 and end is not None:
                # server ignored Range: zero the part and restart
                with open(part, "wb"):
                    pass
                cur = 0
            with open(part, "ab") as f:
                while not self.stop_flag.is_set():
                    # pause mid-stream: blocks here until resumed
                    if not self._pause_event.wait(timeout=1.0):
                        continue
                    if self.stop_flag.is_set():
                        return
                    chunk = r.read(CHUNK_SIZE)
                    if not chunk:
                        return
                    f.write(chunk)
                    # periodic flush: if the PC reboots, the OS does not lose
                    # bytes believed to be on disk
                    if f.tell() % FLUSH_EVERY < CHUNK_SIZE:
                        f.flush()
                        os.fsync(f.fileno())

    # ---------- final assembly ----------

    def _assemble(self):
        with self.assemble_lock:
            if os.path.exists(self.final_path):
                return  # ja montado

            # validation: every part must have exactly the expected size
            for i, (start, end) in enumerate(self.ranges):
                if end is None:
                    continue
                expected = end - start + 1
                p = self._chunk_file(i)
                actual = os.path.getsize(p) if os.path.exists(p) else -1
                if actual != expected:
                    log(f"[{self.did}] part {i+1} incomplete "
                        f"({actual:,}/{expected:,}); aguardando workers")
                    return  # worker ainda escrevendo; monitor chama de novo

            tmp = self.final_path + TMP_SUFFIX
            if len(self.ranges) == 1 and self.ranges[0][1] is None:
                # single stream: part 0 is the whole file
                if os.path.exists(tmp):
                    os.remove(tmp)
                os.replace(self._chunk_file(0), tmp)
            else:
                with open(tmp, "wb") as out:
                    for i in range(len(self.ranges)):
                        with open(self._chunk_file(i), "rb") as f:
                            while True:
                                b = f.read(4 << 20)
                                if not b:
                                    break
                                out.write(b)
                    out.flush()
                    os.fsync(out.fileno())  # garante tudo no disco
                # delete source parts only after the tmp is intact on disk
                for i in range(len(self.ranges)):
                    try:
                        os.remove(self._chunk_file(i))
                    except OSError:
                        pass

            # atomic rename: final file only appears once 100% intact
            os.replace(tmp, self.final_path)
            size = os.path.getsize(self.final_path)
            set_status(self.did, status="completed", done_bytes=size, total=size,
                       speed=0, parts_done=len(self.ranges), percent=100.0)
            log(f"[{self.did}] COMPLETED: {self.final_path} ({size/1e9:.2f} GB)")
            try:
                os.remove(self.state_path)
            except OSError:
                pass

    def stop(self):
        self.stop_flag.set()

    # ---------- pause / resume / cancel ----------

    def pause(self):
        if self.paused:
            return
        self.paused = True
        self._pause_event.clear()   # workers block on this
        set_status(self.did, status="paused", speed=0)
        log(f"[{self.did}] paused")

    def resume(self):
        if not self.paused:
            return
        self.paused = False
        self._pause_event.set()     # workers run again
        set_status(self.did, status="downloading")
        log(f"[{self.did}] resumed")

    def cancel(self, remove_files=True):
        self.stop_flag.set()
        self.paused = False
        self._pause_event.set()     # unblock workers so they can exit
        self.cancelled = True
        set_status(self.did, status="cancelled", speed=0)
        log(f"[{self.did}] cancelled")
        if remove_files:
            threading.Thread(target=self._cleanup, daemon=True).start()

    def _cleanup(self):
        # wait for worker threads to close their file handles, retry on locks
        for attempt in range(6):
            time.sleep(2.0)
            try:
                for i in range(len(self.ranges)):
                    p = self._chunk_file(i)
                    if os.path.exists(p):
                        os.remove(p)
                tmp = (self.final_path + TMP_SUFFIX) if self.final_path else None
                if tmp and os.path.exists(tmp):
                    os.remove(tmp)
                if os.path.exists(self.state_path):
                    os.remove(self.state_path)
                break
            except OSError as e:
                log(f"[{self.did}] cleanup retry {attempt+1}: {e!r}")
        with _lock:
            _status.pop(self.did, None)
        log(f"[{self.did}] files removed")


# ================= HTTP server (extension API) =================

_downloads = {}

class Handler(BaseHTTPRequestHandler):
    def _send(self, code, obj):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a):
        pass

    def do_GET(self):
        if self.path == "/status":
            self._send(200, {"ok": True, "downloads": get_status()})
        elif self.path == "/ping":
            self._send(200, {"ok": True, "version": "2.0"})
        else:
            self._send(404, {"ok": False})

    def do_POST(self):
        length = int(self.headers.get("Content-Length", 0))
        try:
            data = json.loads(self.rfile.read(length) or b"{}")
        except (json.JSONDecodeError, ValueError):
            self._send(400, {"ok": False, "error": "json invalido"})
            return

        if self.path == "/add":
            url = (data.get("url") or data.get("finalUrl") or "").strip()
            if not url.startswith(("http://", "https://")):
                self._send(400, {"ok": False, "error": "url invalida"})
                return
            headers = {}
            if data.get("referer"):
                headers["Referer"] = data["referer"]
            if data.get("cookie"):
                headers["Cookie"] = data["cookie"]

            did = str(int(time.time() * 1000))
            dl = Download(did, url, headers)
            _downloads[did] = dl
            dl.thread.start()
            set_status(did, url=url, status="starting", done_bytes=0)
            log(f"[{did}] new download: {url[:120]}")
            self._send(200, {"ok": True, "id": did})
            return

        did = str(data.get("id", ""))
        dl = _downloads.get(did)
        if not dl:
            self._send(404, {"ok": False, "error": "download nao encontrado"})
            return
        if self.path == "/pause":
            dl.pause()
            self._send(200, {"ok": True})
        elif self.path == "/resume":
            dl.resume()
            self._send(200, {"ok": True})
        elif self.path == "/cancel":
            dl.cancel()
            self._send(200, {"ok": True})
        else:
            self._send(404, {"ok": False})


def start_server():
    srv = ThreadingHTTPServer(("127.0.0.1", PORT), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True, name="http").start()
    log(f"MiniDM ativo em http://127.0.0.1:{PORT} | destino: {DOWNLOAD_DIR}")
    _resume_pending()
    return srv


def _resume_pending():
    """Ao iniciar: ressuscita downloads pendentes saved to state/ (apos crash/reboot)."""
    try:
        files = os.listdir(STATE_DIR)
    except OSError:
        return
    resumed = 0
    for fn in files:
        if not fn.endswith(".json"):
            continue
        path = os.path.join(STATE_DIR, fn)
        try:
            with open(path, encoding="utf-8") as f:
                st = json.load(f)
            url, file_path, ranges = st.get("url"), st.get("file"), st.get("ranges")
            if not (url and file_path and ranges):
                os.remove(path)
                continue
            # already completed? orphan state -> clean
            if os.path.exists(file_path):
                os.remove(path)
                continue
            did = str(int(time.time() * 1000))
            dl = Download(did, url, st.get("headers") or {})
            _downloads[did] = dl
            dl.thread.start()
            set_status(did, url=url, status="resuming", done_bytes=0)
            resumed += 1
            log(f"[{did}] auto-resumed after restart: {os.path.basename(file_path)}")
        except (OSError, json.JSONDecodeError, KeyError) as e:
            log(f"corrupt state {fn}: {e!r}")
    if resumed:
        log(f"{resumed} pending download(s) resumed automatically")


# ================= GUI (dark tkinter) =================

BG = "#0b0b0f"
CARD = "#14141b"
FG = "#e8e8ef"
MUTED = "#8a8a99"
ACCENT = "#7c5cff"
GREEN = "#3ddc84"


def fmt_gb(n):
    return f"{n / 1e9:.2f} GB"


def fmt_speed(bps):
    if bps >= 1e6:
        return f"{bps / 1e6:.1f} MB/s"
    return f"{bps / 1e3:.0f} KB/s"


class App(tk.Tk):
    def __init__(self):
        super().__init__()
        self.title("MiniDM — Download Manager")
        self.geometry("760x560")
        self.configure(bg=BG)
        self.minsize(620, 420)
        # icone na barra de tarefas (AppUserModelID proprio pro Windows
        # nao agrupar com o pythonw.exe generico) — TEM que ser antes
        # da janela existir
        try:
            import ctypes
            ctypes.windll.shell32.SetCurrentProcessExplicitAppUserModelID("MiniDM.App.1")
        except Exception:
            pass
        self._center_window()
        self._dark_titlebar()
        self._apply_icon()
        self._setup_tray()

        style = ttk.Style(self)
        style.theme_use("clam")
        style.configure("DM.Horizontal.TProgressbar",
                        troughcolor="#1d1d27", background=ACCENT,
                        lightcolor=ACCENT, darkcolor=ACCENT,
                        bordercolor=CARD, thickness=10)

        header = tk.Frame(self, bg=BG)
        header.pack(fill="x", padx=24, pady=(18, 6))
        tk.Label(header, text="MiniDM", font=("Segoe UI", 20, "bold"),
                 bg=BG, fg=FG).pack(side="left")
        self.status_lbl = tk.Label(header, text="", font=("Segoe UI", 10),
                                   bg=BG, fg=MUTED)
        self.status_lbl.pack(side="right")

        # ---------- area rolavel (canvas + scrollbar) ----------
        outer = tk.Frame(self, bg=BG)
        outer.pack(fill="both", expand=True, padx=24, pady=8)

        self.canvas = tk.Canvas(outer, bg=BG, highlightthickness=0, bd=0)
        # working but invisible scrollbar: style with no grip/trough
        style.configure("Invisible.Vertical.TScrollbar", gripcount=0,
                        background=BG, troughcolor=BG, bordercolor=BG,
                        arrowcolor=BG, lightcolor=BG, darkcolor=BG)
        self.scrollbar = ttk.Scrollbar(outer, orient="vertical",
                                       command=self.canvas.yview,
                                       style="Invisible.Vertical.TScrollbar")
        self.canvas.configure(yscrollcommand=self.scrollbar.set)
        self.scrollbar.pack(side="right", fill="y")
        self.canvas.pack(side="left", fill="both", expand=True)

        self.body = tk.Frame(self.canvas, bg=BG)
        self._body_win = self.canvas.create_window(
            (0, 0), window=self.body, anchor="nw", tags="body")

        # content width follows the window
        self.canvas.bind("<Configure>", self._on_canvas_configure)
        self.body.bind("<Configure>", self._on_body_configure)

        # mouse wheel (Windows: 120 per click)
        self.canvas.bind_all("<MouseWheel>", self._on_mousewheel)
        self.canvas.bind_all("<Button-4>", lambda e: self.canvas.yview_scroll(-3, "units"))
        self.canvas.bind_all("<Button-5>", lambda e: self.canvas.yview_scroll(3, "units"))

        self.rows = {}  # did -> widgets
        self.row_added = {}  # did -> timestamp (to expire completed)
        self.after(500, self.refresh)

        self.protocol("WM_DELETE_WINDOW", self._hide_to_tray)

    # ---------- scrolling / layout ----------

    def _apply_icon(self):
        """Aplica o icone na janela E na taskbar de forma robusta."""
        ico = os.path.join(BASE_DIR, "minidm.ico")
        png = os.path.join(BASE_DIR, "icon.png")

        # 1) metodo classico (ico)
        try:
            self.iconbitmap(ico)
        except Exception:
            pass

        # 2) iconphoto com imagem PIL multi-tamanho: no Windows, com
        #    iconphoto(True, ...) o Tk atualiza o icone da taskbar tambem
        try:
            from PIL import Image, ImageTk
            img = Image.open(png)
            icons = [ImageTk.PhotoImage(img.resize((s, s), Image.LANCZOS))
                     for s in (16, 24, 32, 48, 64, 128, 256)]
            self._icon_refs = icons  # mantem referencia viva (GC)
            self.iconphoto(True, *icons)
        except Exception:
            pass

    def _center_window(self):
        self.update_idletasks()
        w, h = 760, 560
        sw = self.winfo_screenwidth()
        sh = self.winfo_screenheight()
        x = max(0, (sw - w) // 2)
        y = max(0, (sh - h) // 3)  # 1/3 superior fica melhor que centro absoluto
        self.geometry(f"{w}x{h}+{x}+{y}")

    def _on_canvas_configure(self, event):
        # stretch content to window width
        self.canvas.itemconfigure(self._body_win, width=event.width)

    def _on_body_configure(self, event):
        # update scroll region as content grows/shrinks
        self.canvas.configure(scrollregion=self.canvas.bbox("all"))

    def _on_mousewheel(self, event):
        # only scroll if content is larger than the visible area
        if self.canvas.winfo_height() < self.canvas.bbox("all")[3]:
            self.canvas.yview_scroll(-1 * (event.delta // 120), "units")

    # ---------- tray ----------

    def _setup_tray(self):
        try:
            import pystray
            from PIL import Image
            icon_path = os.path.join(BASE_DIR, "icon.png")
            image = Image.open(icon_path)
            menu = pystray.Menu(
                pystray.MenuItem("Open MiniDM", self._tray_show, default=True),
                pystray.MenuItem("Quit", self._tray_quit),
            )
            self._tray = pystray.Icon("minidm", image, "MiniDM — Download Manager", menu)
            threading.Thread(target=self._tray.run, daemon=True).start()
        except Exception as e:
            self._tray = None
            log(f"tray indisponivel: {e!r}")

    def _tray_show(self, *a):
        self.after(0, self._show_from_tray)

    def _show_from_tray(self):
        self.deiconify()
        self.lift()
        self.focus_force()

    def _tray_quit(self, *a):
        self.after(0, self._quit)

    def _quit(self):
        try:
            if self._tray:
                self._tray.stop()
        except Exception:
            pass
        self.destroy()
        os._exit(0)

    def _hide_to_tray(self):
        self.withdraw()  # hides from taskbar; stays in tray

    def _dark_titlebar(self):
        try:
            import ctypes
            hwnd = ctypes.windll.user32.GetParent(self.winfo_id())
            ctypes.windll.dwmapi.DwmSetWindowAttribute(
                hwnd, 20, ctypes.byref(ctypes.c_int(1)), 4)
        except Exception:
            pass

    def refresh(self):
        self.status_lbl.config(
            text=f"saving to {DOWNLOAD_DIR}")

        with _lock:
            snap = {k: dict(v) for k, v in _status.items()}

        # expires completed rows after 20s; removes rows of vanished downloads
        now = time.time()
        for did, s in snap.items():
            if s.get("status") == "completed":
                self.row_added.setdefault(did, now)
        for did in list(self.rows):
            s = snap.get(did)
            if s is None:
                self._remove_row(did)
            elif s.get("status") == "completed" and now - self.row_added.get(did, 0) > 20:
                self._remove_row(did)
                del snap[did]

        for did, s in snap.items():
            if did not in self.rows:
                self._add_row(did, s)
            self._update_row(did, s)
        self.after(500, self.refresh)

    def _add_row(self, did, s):
        card = tk.Frame(self.body, bg=CARD, highlightthickness=0)
        card.pack(fill="x", pady=6, ipady=10, padx=2)

        top = tk.Frame(card, bg=CARD)
        top.pack(fill="x", padx=16)
        name = os.path.basename(s.get("file") or s.get("url") or "download")
        lbl = tk.Label(top, text=name, font=("Segoe UI", 11, "bold"),
                       bg=CARD, fg=FG, anchor="w")
        lbl.pack(side="left")
        badge = tk.Label(top, text="", font=("Segoe UI", 10, "bold"),
                         bg=CARD, fg=ACCENT)
        badge.pack(side="right")

        bar = ttk.Progressbar(card, style="DM.Horizontal.TProgressbar",
                              maximum=100, value=0, mode="determinate")
        bar.pack(fill="x", padx=16, pady=(10, 6))

        info = tk.Label(card, text="", font=("Segoe UI", 9),
                        bg=CARD, fg=MUTED, anchor="w")
        info.pack(fill="x", padx=16)

        # actions: pause/resume + cancel/clear
        actions = tk.Frame(card, bg=CARD)
        actions.pack(fill="x", padx=16, pady=(8, 0))
        btn_pause = tk.Button(actions, text="⏸ Pause", font=("Segoe UI", 9),
                              bg="#1d1d27", fg=FG, activebackground="#26262f",
                              activeforeground=FG, relief="flat", bd=0,
                              padx=12, pady=4, cursor="hand2",
                              command=lambda d=did: self._toggle_pause(d))
        btn_pause.pack(side="left")
        btn_cancel = tk.Button(actions, text="✕ Cancel", font=("Segoe UI", 9),
                               bg="#2a1520", fg="#ff7a95", activebackground="#3a1e2c",
                               activeforeground="#ff7a95", relief="flat", bd=0,
                               padx=12, pady=4, cursor="hand2",
                               command=lambda d=did: self._cancel(d))
        btn_cancel.pack(side="left", padx=(8, 0))
        # remove from list (files stay on disk)
        btn_remove = tk.Button(actions, text="Remove from list", font=("Segoe UI", 9),
                               bg="#23232e", fg=MUTED, activebackground="#2e2e3a",
                               activeforeground=FG, relief="flat", bd=0,
                               padx=12, pady=4, cursor="hand2",
                               command=lambda d=did: self._remove_from_list(d))
        btn_remove.pack(side="left", padx=(8, 0))

        # container for the part rows (indented)
        parts_box = tk.Frame(card, bg=CARD)
        parts_box.pack(fill="x", padx=16, pady=(8, 0))

        self.rows[did] = {"card": card, "bar": bar, "info": info,
                          "badge": badge, "parts_box": parts_box, "parts": {},
                          "btn_pause": btn_pause, "btn_cancel": btn_cancel,
                          "btn_remove": btn_remove}
        self.row_added[did] = time.time()

    # ---------- button actions ----------

    def _api(self, path, did):
        try:
            req = urllib.request.Request(
                f"http://127.0.0.1:{PORT}{path}",
                data=json.dumps({"id": did}).encode(),
                headers={"Content-Type": "application/json"}, method="POST")
            urllib.request.urlopen(req, timeout=5).read()
        except Exception as e:
            log(f"action {path} failed: {e!r}")

    def _ensure_open_button(self, did, w):
        """Create (once) the active 'Show in folder' button on completed cards."""
        if "btn_open" in w and w["btn_open"].winfo_exists():
            w["btn_open"].pack(side="left", padx=(8, 0))
            return w["btn_open"]
        btn = tk.Button(w["card"], text="📂 Show in folder", font=("Segoe UI", 9),
                        bg="#12251a", fg=GREEN, activebackground="#1a3a28",
                        activeforeground=GREEN, relief="flat", bd=0,
                        padx=12, pady=4, cursor="hand2",
                        command=lambda d=did: self._open_folder(d))
        btn.pack(side="left", padx=(8, 0), after=w["badge"])
        return btn

    def _open_folder(self, did):
        with _lock:
            f = _status.get(did, {}).get("file")
        if f and os.path.exists(f):
            subprocess.Popen(["explorer", "/select,", os.path.normpath(f)])

    def _toggle_pause(self, did):
        # prefer live object state: Download tracks paused reliably
        dl = _downloads.get(did)
        paused = getattr(dl, "paused", False)
        self._api("/resume" if paused else "/pause", did)
        # flip button label instantly
        w = self.rows.get(did)
        if w:
            w["btn_pause"].config(text="▶ Resume" if not paused else "⏸ Pause")
        self.after(300, self.refresh_now)

    def _cancel(self, did):
        self._api("/cancel", did)
        self.after(300, self.refresh_now)

    def _remove_from_list(self, did):
        """Remove only from the UI list; files and state stay on disk."""
        w = self.rows.get(did)
        if w:
            w["card"].destroy()
        self.rows.pop(did, None)
        self.row_added.pop(did, None)

    def refresh_now(self):
        # force immediate refresh (used after actions)
        self.after_cancel(getattr(self, "_refresh_job", None) or 0)
        self.refresh()

    # ---------- parts (tree) ----------

    def _update_parts(self, did, detail):
        """Indented tree: each part with its own bar, size and speed."""
        w = self.rows.get(did)
        if not w:
            return
        box = w["parts_box"]
        total = w["info_total"] if hasattr(w, "info_total") else None

        n = len(detail)
        if n <= 1:
            # single stream: nothing to show
            for child in box.winfo_children():
                child.destroy()
            w["parts"].clear()
            return

        # (re)create rows if the number of parts changed
        if len(w["parts"]) != n:
            for child in box.winfo_children():
                child.destroy()
            w["parts"].clear()
            for i in range(n):
                row = tk.Frame(box, bg="#101018")
                row.pack(fill="x", pady=2, padx=(28, 0), ipady=4)
                # visual tree connector line
                tk.Frame(row, bg=ACCENT, width=2).pack(side="left", fill="y")

                head = tk.Frame(row, bg="#101018")
                head.pack(fill="x", padx=10, pady=(4, 0))
                name = tk.Label(head, text=f"part {i+1}", font=("Segoe UI", 9, "bold"),
                                bg="#101018", fg=FG, anchor="w")
                name.pack(side="left")
                stat = tk.Label(head, text="", font=("Segoe UI", 8),
                                bg="#101018", fg=MUTED, anchor="e")
                stat.pack(side="right")
                bar = ttk.Progressbar(row, style="DM.Horizontal.TProgressbar",
                                      maximum=100, value=0)
                bar.pack(fill="x", padx=10, pady=(2, 4))
                w["parts"][i] = {"row": row, "bar": bar, "stat": stat}

        for i, p in enumerate(detail):
            ui = w["parts"].get(i)
            if not ui:
                continue
            expected = p.get("expected")
            done = p.get("done", 0)
            pct = (done / expected * 100) if expected else 0
            ui["bar"].config(value=min(pct, 100))
            if p.get("complete"):
                txt = f"✔ {fmt_gb(done)}"
            else:
                txt = f"{fmt_gb(done)} / {fmt_gb(expected) if expected else '?'}  ·  {fmt_speed(p.get('speed', 0))}"
            ui["stat"].config(text=txt,
                              fg=GREEN if p.get("complete") else MUTED)

    def _update_row(self, did, s):
        w = self.rows.get(did)
        if not w:
            return
        total = s.get("total", 0)
        done = s.get("done_bytes", 0)
        pct = s.get("percent")
        status = s.get("status", "")
        parts_done, parts_total = s.get("parts_done", 0), s.get("parts_total", 0)

        w["bar"].config(value=pct or 0)

        if status == "completed":
            w["bar"].config(value=100)
            w["badge"].config(text="✔ completed", fg=GREEN)
            w["info"].config(text=f"{fmt_gb(total)} saved to {s.get('file', '')}")
            w["btn_pause"].pack_forget()
            w["btn_cancel"].pack_forget()
            w["btn_open"] = self._ensure_open_button(did, w)
            return

        if status == "error":
            w["badge"].config(text="✖ error", fg="#ff5c7a")
        elif status == "finalizing":
            w["badge"].config(text="assembling file...", fg=GREEN)
        elif status == "paused":
            w["badge"].config(text="⏸ paused", fg=MUTED)
            w["btn_pause"].config(text="▶ Resume")
        else:
            w["badge"].config(text="downloading", fg=ACCENT)
            w["btn_pause"].config(text="⏸ Pause")

        bits = []
        if pct is not None:
            bits.append(f"{pct:.1f}%")
        if total:
            bits.append(f"{fmt_gb(done)} / {fmt_gb(total)}")
        if s.get("speed"):
            bits.append(fmt_speed(s["speed"]))
        if parts_total > 1:
            bits.append(f"{parts_done}/{parts_total} parts")
        w["info"].config(text="  ·  ".join(bits))

        # per-part sub-bars (indented tree)
        self._update_parts(did, s.get("parts_detail") or [])

    def _remove_row(self, did):
        w = self.rows.pop(did, None)
        if w:
            w["card"].destroy()


# ================= main =================

def main():
    # instancia unica: se ja ha um MiniDM rodando, nao abre outro
    import ctypes
    ctypes.windll.kernel32.CreateMutexW.restype = ctypes.c_void_p
    ctypes.windll.kernel32.CreateMutexW.argtypes = [ctypes.c_void_p, ctypes.c_int, ctypes.c_wchar_p]
    mutex = ctypes.windll.kernel32.CreateMutexW(None, False, "MiniDM_SingleInstance")
    already = ctypes.windll.kernel32.GetLastError() == 183  # ERROR_ALREADY_EXISTS
    if already or not mutex:
        log("MiniDM already running - closing duplicate instance")
        return
    start_server()
    app = App()
    app.mainloop()


if __name__ == "__main__":
    main()
