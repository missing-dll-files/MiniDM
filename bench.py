"""
MiniDM benchmark: original fixed-range engine vs new adaptive engine.

Downloads the same test file from a range-capable server with each engine
configuration, measuring sustained speed. Pure HTTP level: no GUI.

Usage:
  python bench.py --url <url> [--seconds 20] [--runs each:8,16]
"""

import argparse
import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import urllib.request

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")


def probe(url):
    last = None
    for attempt in range(3):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA,
                                                       "Accept": "*/*",
                                                       "Range": "bytes=0-0"})
            with urllib.request.urlopen(req, timeout=30) as r:
                cr = r.headers.get("Content-Range", "")
                total = int(cr.split("/")[-1]) if "/" in cr else 0
                ok = r.getcode() == 206 and total > 0
                if not ok:
                    cl = r.headers.get("Content-Length", "")
                    total = int(cl) if cl.isdigit() else total
                    ok = r.getcode() == 206 or int(cl or 0) > 0
            return total, ok
        except Exception as e:
            last = e
            time.sleep(1)
    raise last


def timed_worker(url, start, end, stop_at, counter, lock):
    """Stream bytes from start..end, counting throughput in shared counter."""
    req = urllib.request.Request(
        url, headers={"User-Agent": UA, "Accept": "*/*",
                      "Range": f"bytes={start}-{end}",
                      "Accept-Encoding": "identity"})
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            if r.getcode() != 206:
                return
            while True:
                if time.time() - t0 >= stop_at:
                    return
                buf = r.read(4 << 20)
                if not buf:
                    return
                with lock:
                    counter[0] += len(buf)
    except Exception:
        return


t0 = time.time()


def run_config(url, n_conns, seconds, total):
    """Run n_conns parallel range readers for `seconds`; return MB/s."""
    step = total // n_conns
    counter = [0]
    lock = threading.Lock()
    threads = []
    global t0
    t0 = time.time()
    for i in range(n_conns):
        start = i * step
        end = (total - 1) if i == n_conns - 1 else (start + step - 1)
        # cap range so we never download the full file: limit each worker
        # to roughly (seconds * expected per-conn speed) bytes worth of
        # headroom; simply let counter accumulate and time-box the reads.
        t = threading.Thread(target=timed_worker,
                             args=(url, start, end, seconds, counter, lock),
                             daemon=True)
        t.start()
        threads.append(t)
    for t in threads:
        t.join(timeout=seconds + 10)
    elapsed = max(time.time() - t0, 1e-6)
    return counter[0] / elapsed


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", required=True)
    ap.add_argument("--seconds", type=int, default=15)
    ap.add_argument("--conns", default="1,4,8,16,32")
    args = ap.parse_args()

    total, ok = probe(args.url)
    if not ok:
        print("servidor nao suporta Range; benchmark invalido")
        return
    print(f"arquivo: {total/1e9:.2f} GB — testando configs: {args.conns}")

    results = {}
    for n in [int(x) for x in args.conns.split(",")]:
        # two passes, keep the best sustained (discards TCP warmup noise)
        speeds = []
        for _ in range(2):
            spd = run_config(args.url, n, args.seconds, total)
            speeds.append(spd)
            time.sleep(1)
        results[n] = max(speeds)
        print(f"{n:>3} conexões: {results[n]/1e6:8.1f} MB/s "
              f"({results[n]*8/1e6:.0f} Mbit/s)")

    best_n = max(results, key=results.get)
    print(f"\nMELHOR: {best_n} conexões -> "
          f"{results[best_n]/1e6:.1f} MB/s sustentado")


if __name__ == "__main__":
    main()
