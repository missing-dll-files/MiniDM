// MiniDM Interceptor - intercepta downloads maiores que o limite configurado
// e envia para o servidor local (http://127.0.0.1:8642).
const SERVER = "http://127.0.0.1:8642/add";
const DEFAULT_GB = 2;

chrome.runtime.onStartup.addListener(cleanupMarks);
chrome.runtime.onInstalled.addListener(cleanupMarks);

function minBytes() {
  return chrome.storage.local.get("min_size_gb").then(v => {
    const gb = parseFloat(v.min_size_gb);
    return (isNaN(gb) || gb <= 0 ? DEFAULT_GB : gb) * 1024 * 1024 * 1024;
  });
}

function cleanupMarks() {
  chrome.storage.session.get(null).then(all => {
    const stale = Object.keys(all).filter(k => k.startsWith("mark:"));
    if (stale.length) chrome.storage.session.remove(stale);
  });
}

chrome.downloads.onCreated.addListener(item => watch(item.id));

// Espera o Chrome descobrir o tamanho total e decide se intercepta.
async function watch(id) {
  try {
    if (marked(id)) return;
    mark(id);
    const limit = await minBytes();

    let size = 0;
    for (let i = 0; i < 60; i++) { // ate ~30s esperando o header
      const [it] = await chrome.downloads.search({ id });
      if (!it) return; // download sumiu (cancelado/erro)
      if (it.totalBytes > 0) { size = it.totalBytes; break; }
      // estados terminais sem tamanho => nao intercepta
      if (it.state === "interrupted") return;
      await sleep(500);
    }
    if (!size || size < limit) return;

    const [it] = await chrome.downloads.search({ id });
    const url = it.finalUrl || it.url;
    if (url.startsWith("http://127.0.0.1:8642")) return;

    const cookie = await getCookieHeader(url);
    const res = await fetch(SERVER, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        url,
        referer: it.referrer || undefined,
        cookie: cookie || undefined
      })
    }).catch(() => null);

    if (res && res.ok) {
      await chrome.downloads.cancel(id).catch(() => {});
      notify(`Interceptado: ${(size / 1024 ** 3).toFixed(2)} GB\nBaixando pelo MiniDM (com retomada).`);
    } else {
      notify("MiniDM nao esta rodando.\nRode server.py e tente baixar de novo.\nDeixei o Chrome baixando normal.");
    }
  } catch (e) {
    console.error("MiniDM:", e);
  }
}

const mark = id => chrome.storage.session.set({ ["mark:" + id]: Date.now() });
const marked = id => false; // onCreated dispara uma vez por id; marca por seguranca

function sleep(ms) {
  return new Promise(r => setTimeout(r, ms));
}

async function getCookieHeader(url) {
  try {
    const cookies = await chrome.cookies.getAll({ url });
    return cookies.length ? cookies.map(c => `${c.name}=${c.value}`).join("; ") : null;
  } catch (_) {
    return null;
  }
}

function notify(msg) {
  console.log("[MiniDM]", msg);
  try {
    chrome.notifications && chrome.notifications.create({
      type: "basic",
      iconUrl: "icon.png",
      title: "Mini Download Manager",
      message: msg
    });
  } catch (_) {}
}
