"""Local HTTP server with Range support for benchmarking MiniDM engines."""
import functools
import os
import sys
from http.server import ThreadingHTTPServer, SimpleHTTPRequestHandler

FILE = sys.argv[1]
PORT = int(sys.argv[2]) if len(sys.argv) > 2 else 8765

# serve only the bench file, with proper Range support
handler = functools.partial(SimpleHTTPRequestHandler,
                            directory=os.path.dirname(FILE))
# Sparse file exists on disk; SimpleHTTPRequestHandler supports Range on
# it via send_head -> actually it does NOT support Range by default.
# Implement minimal Range support:


class RangeHandler(SimpleHTTPRequestHandler):
    def send_head(self):
        path = os.path.abspath(self.translate_path(self.path))
        if os.path.basename(path) != os.path.basename(FILE) \
                or not os.path.exists(path):
            return super().send_head()
        size = os.path.getsize(path)
        rng = self.headers.get("Range", "")
        f = open(path, "rb")
        if rng.startswith("bytes="):
            start_s, _, end_s = rng[6:].partition("-")
            start = int(start_s) if start_s else 0
            end = int(end_s) if end_s else size - 1
            end = min(end, size - 1)
            self.send_response(206)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Range",
                             f"bytes {start}-{end}/{size}")
            self.send_header("Content-Length", str(end - start + 1))
            self.end_headers()
            f.seek(start)
            self._range_left = end - start + 1
            self._range_file = f
            return _RangeFile(f, end - start + 1)
        self.send_response(200)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(size))
        self.end_headers()
        return f

    def copyfile(self, source, outputfile):
        if isinstance(source, _RangeFile):
            left = source.left
            while left > 0:
                b = source.read(min(1 << 20, left))
                if not b:
                    break
                outputfile.write(b)
                left -= len(b)
            source.close()
        else:
            super().copyfile(source, outputfile)


class _RangeFile:
    def __init__(self, f, left):
        self.f = f
        self.left = left

    def read(self, n):
        n = min(n, self.left)
        if n <= 0:
            return b""
        b = self.f.read(n)
        self.left -= len(b)
        return b

    def close(self):
        self.f.close()


srv = ThreadingHTTPServer(("127.0.0.1", PORT), RangeHandler)
print(f"serving {FILE} on http://127.0.0.1:{PORT}/"
      f"{os.path.basename(FILE)}", flush=True)
srv.serve_forever()
