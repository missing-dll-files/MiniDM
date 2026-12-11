# MiniDM — Mini Download Manager

A lightweight download manager in **pure Python (stdlib + tkinter)** featuring:

- 🖤 **Modern dark-mode UI** (no console, single window)
- 🧩 **Adaptive multi-connection engine**: dynamic 64 MiB blocks, starting with 2 connections and comparing 1, 2, 4 and 8 as needed (global cap of 16 across multipart downloads)
- 💾 **Storage-aware pacing**: Windows volume latency and queue depth guide a shared I/O budget for downloads and assembly so competing tasks can get disk time
- 🔁 **Crash-proof resume**: internet drops, app closed, PC reboot or power loss — **never restarts from zero**
- 🛡️ **Guaranteed integrity**: the final file only appears once it is 100% intact (atomic assembly with `fsync`)
- 🧲 **Automatic Chrome interception**: downloads over 2 GB go straight to the manager, no torrent needed
- 📊 **Real-time progress**: overall bar + **individual bar, size and speed for every part**
- ⏯ **Pause / Resume / Cancel buttons** right on each download card
- 📂 **"Show in folder"** button once a download completes
- 🖥️ **System tray**: minimizing/closing goes to the tray (near the clock), starts with Windows
- 🔒 **Single instance**: launching it twice never spawns a duplicate

---

## How it works

```
Chrome (download > 2 GB)
      │  MiniDM Interceptor extension intercepts
      ▼
MiniDM (app.py)  ── dark tkinter GUI + local HTTP server :8642
      │
      ▼
engine.py  ── adaptive multi-connection downloader (64 MB dynamic blocks)
      │
      ├── block 1 ──┐
      ├── block 2   │  1, 2, 4 or 8 connections (Range requests),
      ├── ...       │  each block saved to .cN.part, progress saved every 8 s
      └── block N ──┘
      │
      ▼
atomic assembly: merge blocks → .tmp → fsync → rename to final
      │
      ▼
C:\Users\<you>\Downloads\final-file.rar   (100% intact)
```

### Anti-corruption layers

| Layer | Protection |
|---|---|
| Progress journal | Block progress is persisted to `state/` at most every 8 s, so a reboot loses seconds, not gigabytes |
| Per-block validation | Before assembling, every block is checked for the exact size of its Range |
| Atomic assembly | Final file is built as `.tmp` → `fsync` → **renamed**. A "final file" only exists when it is already intact |
| Blocks deleted last | The `.cN.part` files are removed **after** the final file is confirmed on disk |
| Safe state adoption | On startup the app only resumes a state file when URL, size and filename match **and** real `.part` data exists; a claim registry stops two downloads sharing one state |
| Instant cancel | Cancel deletes its state immediately, refuses later saves and retries file cleanup, so a cancelled download can never come back |
| Auto-resume on startup | The app scans `state/` on boot and revives genuinely pending downloads by itself |
| URL refresh | Session-token URLs (gofile etc.) that expire: workers re-resolve the redirect to get a fresh token (HTTP 403/410/419/429) |
| Range-loss fallback | If a server stops honoring `Range` mid-download, the engine keeps the contiguous bytes already written and finishes via one connection instead of hanging |
| Automatic retry | Network drops: each block reconnects every 5 s, always from the last byte |

---

## Installation

### Requirements
- **Windows 10/11**
- **Python 3.10+** — [python.org/downloads](https://www.python.org/downloads/) (check "Add to PATH")
- Python dependencies (only 2, both tiny):

```
pip install pystray pillow
```

### Steps

1. **Clone or download** this repository;

2. **Install dependencies**:
   ```
   pip install pystray pillow
   ```

3. **(Optional) tweak paths** at the top of `app.py` — most people don't need to:
   - `DOWNLOAD_DIR`: destination folder (default: `~/Downloads`)
   - `MAX_PARTS` / `MIN_BYTES_PER_PART`: legacy single-download cap (the v2 engine plans its own 64 MB blocks)
   - `PORT`: local server port (default: 8642)

4. **Install the Chrome extension**:
   - Open `chrome://extensions`
   - Enable **Developer mode** (top right)
   - **Load unpacked** → select the `extension/` folder
   - In the extension panel you can change the 2 GB threshold

5. **Start MiniDM**: double-click `start_minidm.bat`. The first run builds
   `MiniDM.exe` using the Windows .NET Framework compiler. The executable hosts
   Python inside the MiniDM process, so Task Manager shows MiniDM and its icon.

   To start it with Windows:
    - `Win+R` → `shell:startup` → Enter
    - Create a shortcut to `start_minidm.bat` in that folder. If you have an
      older shortcut that runs `pythonw.exe`, replace it.

---

## Usage

1. MiniDM starts with Windows (tray icon near the clock);
2. Download anything in Chrome as usual;
3. Files **larger than 2 GB** are intercepted automatically:
   - "Intercepted: X GB" notification;
   - Chrome cancels its download and MiniDM takes over;
4. Watch the window: overall bar, %, size, speed and **each active block with its own bar/speed**;
5. Pause ⏸ / Resume ▶ / Cancel ✕ any download right from its card;
6. Completed downloads get a **📂 Show in folder** button;
7. Close/minimize freely — it lives in the tray. If the PC dies mid-download, next boot **the download continues alone from where it stopped**.

### Changing the interception threshold
Extension panel (MiniDM icon in Chrome → options): threshold in GB, default **2 GB**.

---

## Project layout

```
MiniDM/
├── app.py              # GUI + local HTTP server + Chrome bridge
├── engine.py           # adaptive multi-connection download engine
├── disk_pacing.py      # shared storage monitoring and I/O budget
├── icon.png / minidm.ico
├── extension/          # Chrome extension (Manifest V3)
│   ├── manifest.json
│   ├── background.js   # intercepts downloads over the threshold, posts to the server
│   └── options.html    # panel: configurable threshold + live progress
├── bench.py            # throughput benchmark for the engine
├── bench_server.py     # local Range-capable server used by the benchmark
├── state/              # (generated) pending-download state (JSON)
├── logs/               # (generated) minidm.log
├── MiniDM.cs           # Windows executable entry point
└── start_minidm.bat    # builds and starts MiniDM.exe
```

### How each piece works

**`engine.py`**
- `Download`: splits the file into dynamic 64 MB blocks (16 MB minimum tail),
  schedules them onto a worker pool, and owns resume/cancel/state logic;
- `_adaptive_phase` starts with 2 workers. It compares sustained speed when
  there is enough work left, requires more than 10% gain to add workers, and
  prefers the lower count if it retains at least 95% of the measured speed.
  It reduces the count under sustained disk pressure and reevaluates later;
- a process-wide governor caps multipart connections at 16 and makes new
  multipart downloads wait for capacity;
- on Windows, download and assembly threads run in background mode so
  foreground work gets higher I/O priority;
- `disk_pacing.py` samples average read/write response time and queue depth
  on local Windows volumes. Downloads and assembly share a rate limit per
  volume, reduced under sustained pressure and gradually relaxed when the
  disk recovers. If measurements are unavailable, the shared cap is 48 MiB/s;
- `_chunk_worker`: retry loop — HTTP 403/410/419/429 triggers URL refresh;
- `_assemble_loop`: validates sizes → merges into `.tmp` → `fsync` →
  `os.replace` (atomic).

**`app.py`**
- `Download(_engine.Download)`: wires the engine into the app's folders/status;
- `ThreadingHTTPServer` on port **8642**: receives the extension's URL
  (`POST /add`), exposes progress (`GET /status`), plus `POST /pause`,
  `/resume`, `/cancel`;
- `App(tk.Tk)`: dark GUI with scrollable canvas, per-download cards, indented
  per-block sub-bars (bounded to 24 visible rows), pixel-based wheel scrolling,
  taskbar icon (AppUserModelID) and tray (pystray).

**`extension/background.js`**
- Listens to `chrome.downloads.onCreated`, waits for Chrome to report a
  **stable** `totalBytes` (up to ~30 s);
- Only intercepts when that stable size is `>= threshold` (2 GB default) and
  the URL is `http(s)`; posts `url + cookies + referer + size` to
  `http://127.0.0.1:8642/add` and cancels Chrome's download;
- If MiniDM isn't running or rejects the download, it **doesn't cancel** —
  Chrome downloads normally (the download is never lost).

**`state/*.json`**
- `{url, file, total, chunks, headers}` per pending download — this is what
  makes reboot-resume possible without depending on the browser. Only adopted
  when URL, size and filename match and real `.part` data exists.

---

## FAQ

**Does it work with any site?**
Any HTTP server that accepts `Range` (almost all of them: gofile, SteamRIP,
GOG, GitHub releases, CDNs in general). Servers without Range support download
in a single connection but keep stream-level resume.

**What if the URL token expires mid-download (gofile, etc.)?**
Workers detect HTTP 403/410/419/429 and re-resolve the URL (following
redirects) to grab a fresh token automatically.

**Can I pause?**
Yes — the ⏸ Pause button freezes all workers (they finish their current read
buffer first, so it takes a couple of seconds). ▶ Resume continues from the
exact same byte.

**Why not torrent?**
No need — it works with direct HTTP/HTTPS links from any source.

---

## License

MIT — do whatever you want, just keep the copyright notice.
