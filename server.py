"""
Mini Download Manager - servidor local (apenas stdlib, sem dependencias).
Recebe downloads grandes (>2GB) interceptados pela extensao do Chrome
e baixa com suporte a retomada (Range), nunca recomecando do zero.

Uso:  python server.py
Logs em:  C:\\Users\\LUCAS\\DownloadManager\\logs
"""

import json
import os
import re
import sys
import threading
import time
import traceback
import urllib.error
import urllib.request
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlparse

PORT = 8642
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DOWNLOAD_DIR = os.path.join(os.path.expanduser("~"), "Downloads")
LOG_DIR = os.path.join(BASE_DIR, "logs")
STATE_DIR = os.path.join(BASE_DIR, "state")
CHUNK_SIZE = 1 << 20          # 1 MB por leitura
MAX_PARALLEL = 8              # conexoes paralelas por arquivo
STATUS_INTERVAL = 5.0         # seg entre updates de status

os.makedirs(DOWNLOAD_DIR, exist_ok=True)
os.makedirs(LOG_DIR, exist_ok=True)
os.makedirs(STATE_DIR, exist_ok=True)

_lock = threading.Lock()
_status = {}  # id -> dict de progresso


def log(msg):
    line = f"[{datetime.now().strftime('%H:%M:%S')}] {msg}"
    with _lock:
        print(line, flush=True)
    try:
        with open(os.path.join(LOG_DIR, "server.log"), "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except OSError:
        pass


def set_status(did, **kw):
    with _lock:
        s = _status.setdefault(did, {})
        s.update(kw)


def get_status():
    with _lock:
        snap = {k: dict(v) for k, v in _status.items()}
    for s in snap.values():
        done = s.get("done_bytes", 0)
        total = s.get("total", 0)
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
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        "Accept": "*/*",
        "Accept-Encoding": "identity",
    }
    if headers:
        h.update(headers)
    if range_start is not None:
        h["Range"] = f"bytes={range_start}-{range_end or ''}"
    return urllib.request.Request(url, headers=h)


class Downloader:
    def __init__(self, did, url, headers=None):
        self.did = did
        self.url = url
        self.headers = headers or {}
        self.final_path = None
        self.part_path = None
        self.state_path = os.path.join(STATE_DIR, f"{did}.json")
        self.stop_flag = threading.Event()
        self.thread = threading.Thread(target=self.run, daemon=True, name=f"dl-{did}")

    # ---------- helpers ----------

    def _probe(self):
        """Descobre tamanho total, se o servidor suporta Range e o nome do arquivo."""
        filename = None
        total_size = None
        supports_range = False
        # tentativa 1: Range 0-0 (barato e conclusivo quando aceito)
        try:
            req = build_request(self.url, self.headers, range_start=0, range_end=0)
            with urllib.request.urlopen(req, timeout=30) as r:
                cd = r.headers.get("Content-Disposition", "")
                filename = parse_filename(cd)
                if r.getcode() == 206:
                    m = re.match(r"bytes\s+\d+-\d+/(\d+)", r.headers.get("Content-Range", ""))
                    if m:
                        return int(m.group(1)), True, filename
                size = r.headers.get("Content-Length", "")
                if size.isdigit() and int(size) == 1:
                    pass  # respondeu 200 com 1 byte: sem info de tamanho
        except urllib.error.HTTPError as e:
            if e.code not in (416, 400):
                pass  # cai para tentativa 2
        except (urllib.error.URLError, OSError):
            pass

        # tentativa 2: GET normal, le cabecalho e fecha
        req = build_request(self.url, self.headers)
        with urllib.request.urlopen(req, timeout=30) as r:
            cd = r.headers.get("Content-Disposition", "")
            filename = filename or parse_filename(cd)
            size = r.headers.get("Content-Length", "")
            total = int(size) if size.isdigit() else None
        return total, False, filename

    def _final_redirect_url(self):
        try:
            req = build_request(self.url, self.headers, range_start=0, range_end=0)
            req.get_method = lambda: "GET"
            opener = urllib.request.build_opener(_NoRedirect())
            with opener.open(req, timeout=30) as r:
                return r.geturl()
        except _RedirectCaught as e:
            return e.url
        except Exception:
            return self.url

    # ---------- main ----------

    def run(self):
        try:
            self.url = self._final_redirect_url()
            total, supports_range, cd_name = self._probe()
            filename = safe_name(cd_name or os.path.basename(urlparse(self.url).path))
            if not os.path.splitext(filename)[1] and total:
                filename += ".bin"

            # retomada entre reinicios do servidor: procurar .part existente
            # com nome correspondente (mesma URL registrada no estado)
            pending = None
            for fn in os.listdir(STATE_DIR):
                if not fn.endswith(".json"):
                    continue
                try:
                    with open(os.path.join(STATE_DIR, fn), encoding="utf-8") as f:
                        st = json.load(f)
                    if st.get("url") == self.url and st.get("file"):
                        pending = st
                        self.state_path = os.path.join(STATE_DIR, fn)
                        break
                except (OSError, json.JSONDecodeError):
                    continue

            if pending:
                self.final_path = pending["file"]
                self.part_path = self.final_path + ".minidm.part"
                log(f"[{self.did}] retomando sessao anterior: {os.path.basename(self.final_path)}")
            else:
                self.final_path = unique_path(os.path.join(DOWNLOAD_DIR, filename))
                self.part_path = self.final_path + ".minidm.part"
                with open(self.state_path, "w", encoding="utf-8") as f:
                    json.dump({"url": self.url, "file": self.final_path}, f)

            done = os.path.getsize(self.part_path) if os.path.exists(self.part_path) else 0

            set_status(self.did, file=self.final_path, total=total or 0,
                       done_bytes=done, status="baixando")
            log(f"[{self.did}] {filename} -> {self.final_path} "
                f"({(total or 0)/1e9:.2f} GB, range={'sim' if supports_range else 'nao'})")

            # se o arquivo .part ja esta completo
            if total and done >= total:
                os.replace(self.part_path, self.final_path)
                self._finish(total)
                return

            if not supports_range and done:
                # servidor nao suporta retomada: recomeca (raro em hosts grandes)
                os.remove(self.part_path)

            while not self.stop_flag.is_set():
                resume_from = os.path.getsize(self.part_path) if os.path.exists(self.part_path) else 0
                if total and resume_from >= total:
                    break
                try:
                    self._download_loop(resume_from, total)
                    break
                except (urllib.error.URLError, ConnectionError, TimeoutError,
                        OSError, http_client_errors()) as e:
                    if self.stop_flag.is_set():
                        break
                    set_status(self.did, status=f"conexao caiu; retomando em 5s")
                    log(f"[{self.did}] erro: {e!r} -> retomando em 5s de "
                        f"{os.path.getsize(self.part_path) if os.path.exists(self.part_path) else 0:,}")
                    time.sleep(5)

            final_size = os.path.getsize(self.part_path) if os.path.exists(self.part_path) else 0
            if total and final_size >= total:
                os.replace(self.part_path, self.final_path)
                self._finish(total)
            else:
                set_status(self.did, status="parado")
                log(f"[{self.did}] pausado em {final_size:,} bytes")
        except Exception:
            set_status(self.did, status="erro")
            log(f"[{self.did}] ERRO:\n{traceback.format_exc()}")

    def _download_loop(self, resume_from, total):
        req = build_request(self.url, self.headers,
                            range_start=resume_from if (resume_from or supports_resume(total)) else None)
        last_status = time.time()
        with urllib.request.urlopen(req, timeout=60) as r, \
                open(self.part_path, "ab") as f:
            if resume_from and r.getcode() == 200 and total:
                # servidor ignorou Range: recomeca do zero
                f.seek(0)
                f.truncate()
                resume_from = 0
            set_status(self.did, status="baixando", total=total or 0)
            last = time.time()
            last_bytes = resume_from
            done = resume_from
            while not self.stop_flag.is_set():
                chunk = r.read(CHUNK_SIZE)
                if not chunk:
                    break
                f.write(chunk)
                done += len(chunk)
                now = time.time()
                if now - last >= 1.0:
                    speed = (done - last_bytes) / (now - last)
                    last, last_bytes = now, done
                    if now - last_status >= STATUS_INTERVAL:
                        last_status = now
                        set_status(self.did, done_bytes=done, speed=speed,
                                   total=total or 0, status="baixando")
            set_status(self.did, done_bytes=done, speed=0)

    def _finish(self, total):
        size = os.path.getsize(self.final_path)
        set_status(self.did, status="concluído", done_bytes=size, total=size, speed=0)
        log(f"[{self.did}] CONCLUÍDO: {self.final_path} ({size/1e9:.2f} GB)")
        try:
            os.remove(self.state_path)
        except OSError:
            pass

    def stop(self):
        self.stop_flag.set()


# ---------------- HTTP API ----------------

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


def http_client_errors():
    import http.client
    return http.client.HTTPException


def supports_resume(total):
    return total is None or total > 0


class _RedirectCaught(Exception):
    def __init__(self, url):
        self.url = url


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise _RedirectCaught(newurl)


def http_client_errors():
    import http.client
    return http.client.HTTPException


def supports_resume(total):
    return total is None or total > 0


# ---------------- HTTP API ----------------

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
            self._send(200, {"ok": True, "version": "1.0"})
        else:
            self._send(404, {"ok": False})

    def do_POST(self):
        if self.path != "/add":
            self._send(404, {"ok": False})
            return
        length = int(self.headers.get("Content-Length", 0))
        try:
            data = json.loads(self.rfile.read(length) or b"{}")
        except json.JSONDecodeError:
            self._send(400, {"ok": False, "error": "json inválido"})
            return
        url = (data.get("url") or data.get("finalUrl") or "").strip()
        if not url.startswith(("http://", "https://")):
            self._send(400, {"ok": False, "error": "url inválida"})
            return
        headers = {}
        if data.get("referer"):
            headers["Referer"] = data["referer"]
        if data.get("cookie"):
            headers["Cookie"] = data["cookie"]

        did = str(int(time.time() * 1000))
        dl = Downloader(did, url, headers)
        dl.thread.start()
        with _lock:
            _status[did] = {"url": url, "status": "iniciando", "done_bytes": 0}
        log(f"[{did}] novo download: {url[:120]}")
        self._send(200, {"ok": True, "id": did})


def main():
    srv = ThreadingHTTPServer(("127.0.0.1", PORT), Handler)
    log(f"Mini Download Manager ativo em http://127.0.0.1:{PORT}")
    log(f"Pasta de destino: {DOWNLOAD_DIR}")
    log("Aguardando downloads interceptados pela extensao do Chrome...")
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        log("Encerrando...")


if __name__ == "__main__":
    main()
