# MiniDM — Mini Download Manager

A lightweight download manager in **pure Python (stdlib + tkinter)** featuring:

- 🖤 **Modern dark-mode UI** (no console, single window)
- 🧩 **Multi-part parallel downloads** (up to 8 simultaneous connections)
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
      ├── part 1 ──┐
      ├── part 2   │  8 parallel HTTP connections (Range requests)
      ├── ...      │  each part saved to .cN.part, fsync every 16 MB
      └── part 8 ──┘
      │
      ▼
atomic assembly: merge parts → .tmp → fsync → rename to final
      │
      ▼
C:\Users\<you>\Downloads\final-file.rar   (100% intact)
```

### Anti-corruption layers

| Layer | Protection |
|---|---|
| `fsync` every 16 MB per part | If the PC reboots, the OS can't "lose" bytes that were only in memory |
| Per-part validation | Before assembling, checks every part has the exact size of its Range |
| Atomic assembly | Final file is built as `.tmp` → `fsync` → **renamed**. A "final file" only exists when it is already intact |
| Parts deleted last | The `.cN.part` files are removed **after** the final file is confirmed on disk |
| Auto-resume on startup | The app scans `state/` on boot and revives pending downloads by itself |
| URL refresh | Session-token URLs (gofile etc.) that expire: workers re-resolve the redirect to get a fresh token (HTTP 403/410/419/429) |
| Automatic retry | Network drops: each part reconnects every 5s, always from the last byte |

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
   - `MAX_PARTS`: parallel connections per file (default: 8)
   - `MIN_BYTES_PER_PART`: minimum size per part (default: 256 MB)

4. **Install the Chrome extension**:
   - Open `chrome://extensions`
   - Enable **Developer mode** (top right)
   - **Load unpacked** → select the `extension/` folder
   - In the extension panel you can change the 2 GB threshold

5. **Start with Windows**: copy/create a shortcut to `app.py` (using `pythonw.exe`)
   in the startup folder:
   - `Win+R` → `shell:startup` → Enter
   - Create a shortcut pointing to:
     ```
     "C:\path\to\pythonw.exe" "C:\path\to\MiniDM\app.py"
     ```

---

## Usage

1. MiniDM starts with Windows (tray icon near the clock);
2. Download anything in Chrome as usual;
3. Files **larger than 2 GB** are intercepted automatically:
   - "Intercepted: X GB" notification;
   - Chrome cancels its download and MiniDM takes over;
4. Watch the window: overall bar, %, size, speed and **the N parts each with their own bar/speed**;
5. Pause ⏸ / Resume ▶ / Cancel ✕ any download right from its card;
6. Completed downloads get a **📂 Show in folder** button;
7. Close/minimize freely — it lives in the tray. If the PC dies mid-download, next boot **the download continues alone from where it stopped**.

### Changing the interception threshold
Extension panel (MiniDM icon in Chrome → options): threshold in GB, default **2 GB**.

---

## Project layout

```
MiniDM/
├── app.py              # everything-in-one: multi-part downloader + server + GUI
├── icon.png / minidm.ico
├── extension/          # Chrome extension (Manifest V3)
│   ├── manifest.json
│   ├── background.js   # intercepts downloads over the threshold, posts to the server
│   └── options.html    # panel: configurable threshold + live progress
├── state/              # (generated) pending-download state (JSON)
├── logs/               # (generated) minidm.log
└── start_minidm.bat    # optional launcher
```

### How each piece works

**`app.py`**
- `Download`: plans the Ranges (splits total size into N parts), starts one
  thread per part, each writing to `file.cN.part`;
- `_chunk_stream`: opens a connection with `Range: bytes=X-Y`, reads in 1 MB
  chunks, `fsync` every 16 MB;
- `_chunk_worker`: retry loop — HTTP 403/410/419/429 triggers URL refresh;
- `_assemble`: validates sizes → merges into `.tmp` → `fsync` → `os.replace`
  (atomic);
- `ThreadingHTTPServer` on port **8642**: receives the extension's URL
  (`POST /add`), exposes progress (`GET /status`), plus `POST /pause`,
  `/resume`, `/cancel`;
- `App(tk.Tk)`: dark GUI with scrollable canvas, per-download cards, indented
  per-part sub-bars, taskbar icon (AppUserModelID) and tray (pystray).

**`extension/background.js`**
- Listens to `chrome.downloads.onCreated`, waits for Chrome to discover the
  `totalBytes` (up to 30 s);
- If `totalBytes >= threshold` (2 GB default): posts `url + cookies + referer`
  to `http://127.0.0.1:8642/add` and cancels Chrome's download;
- If MiniDM isn't running, it **doesn't cancel** — Chrome downloads normally
  (the download is never lost).

**`state/*.json`**
- `{url, file, ranges, headers}` per pending download — this is what makes
  reboot-resume possible without depending on the browser.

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
Yes — the ⏸ Pause button freezes all parts (they finish their current 1 MB
chunk first, so it takes a couple of seconds). ▶ Resume continues from the
exact same byte.

**Why not torrent?**
No need — it works with direct HTTP/HTTPS links from any source.

---

## License

MIT — do whatever you want, just keep the copyright notice.
