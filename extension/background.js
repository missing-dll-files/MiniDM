// MiniDM Interceptor - intercepta downloads maiores que o limite configurado
// e envia para o servidor local (http://127.0.0.1:8642).
const SERVER = "http://127.0.0.1:8642/add";
const DEFAULT_GB = 2;
const GB = 1024 * 1024 * 1024;

// onCreated can fire more than once for the same id in some Chrome versions.
// The old code stored a mark but marked() was hard-coded to false.
const seen = new Set();

chrome.downloads.onCreated.addListener(item => {
  if (!item || item.id == null) return;
  if (seen.has(item.id)) return;
  seen.add(item.id);
  watch(item.id);
});

async function effectiveLimit() {
  try {
    const v = await chrome.storage.local.get("min_size_gb");
    const gb = parseFloat(v.min_size_gb);
    return (isNaN(gb) || gb <= 0 ? DEFAULT_GB : gb) * GB;
  } catch (_) {
    return DEFAULT_GB * GB;
  }
}

const isHttp = u => /^https?:\/\//i.test(u || "");

// Espera o Chrome descobrir o tamanho total e decide se intercepta.
async function watch(id) {
  try {
    const limit = await effectiveLimit();

    const [first] = await chrome.downloads.search({ id });
    if (!first) return;
    const firstUrl = first.finalUrl || first.url;
    if (!isHttp(firstUrl)) return; // blob:/data:/file: never go to MiniDM
    if (firstUrl.startsWith("http://127.0.0.1:8642")) return;

    // Exige um tamanho estavel: nao decide com base em um totalBytes
    // transitorio (isso interceptava arquivos menores que o limite).
    let size = 0;
    let prev = -1;
    let stable = 0;
    for (let i = 0; i < 60; i++) { // ate ~30s esperando o header
      const [it] = await chrome.downloads.search({ id });
      if (!it) return; // download sumiu (cancelado/erro)
      if (it.state === "interrupted") return;
      if (it.totalBytes > 0) {
        if (it.totalBytes === prev) {
          stable += 1;
          if (stable >= 2) { size = it.totalBytes; break; }
        } else {
          prev = it.totalBytes;
          stable = 1;
        }
      }
      await sleep(500);
    }
    if (!size) return; // tamanho desconhecido: deixa o Chrome baixar
    if (size < limit) {
      console.log("[MiniDM] not intercepting:", (size / GB).toFixed(2),
                  "GB <", (limit / GB).toFixed(2), "GB");
      return;
    }

    // Re-check right before handing over (download may have changed).
    const [it] = await chrome.downloads.search({ id });
    if (!it || it.state === "interrupted") return;
    if (it.totalBytes > 0) size = it.totalBytes;
    if (size < limit) return;

    const url = it.finalUrl || it.url;
    if (!isHttp(url) || url.startsWith("http://127.0.0.1:8642")) return;

    const cookie = await getCookieHeader(url);
    const res = await fetch(SERVER, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        url,
        referer: it.referrer || undefined,
        cookie: cookie || undefined,
        size: size,
        min_size: limit
      })
    }).catch(() => null);

    if (res && res.ok) {
      await chrome.downloads.cancel(id).catch(() => {});
      notify(`Interceptado: ${(size / GB).toFixed(2)} GB\n` +
             `Baixando pelo MiniDM (com retomada).`);
    } else {
      const why = res ? `HTTP ${res.status}` : "sem conexao";
      notify("MiniDM nao aceitou o download (" + why + ").\n" +
             "Deixei o Chrome baixando normalmente.");
    }
  } catch (e) {
    console.error("MiniDM:", e);
  }
}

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
