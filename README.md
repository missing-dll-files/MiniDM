# MiniDM — Mini Download Manager

Gerenciador de downloads leve, em **Python puro (stdlib + tkinter)**, com:

- 🖤 **Interface dark mode** moderna (sem console, janela única)
- 🧩 **Download em múltiplas partes paralelas** (até 8 conexões simultâneas)
- 🔁 **Retomada à prova de falhas**: queda de internet, fechar o programa, reinício ou queda de luz — **nunca recomeça do zero**
- 🛡️ **Integridade garantida**: o arquivo final só aparece quando está 100% íntegro (montagem atômica com `fsync`)
- 🧲 **Interceptação automática no Chrome**: downloads maiores que 2 GB vão direto pro gerenciador, sem torrent
- 📊 **Progresso em tempo real**: barra geral + barra, peso e velocidade **individuais de cada parte**
- 🖥️ **System tray**: minimizar/fechar vai pra bandeja (perto do relógio), abre com o Windows

---

## Como funciona

```
Chrome (download > 2 GB)
      │  extensão MiniDM Interceptor intercepta
      ▼
MiniDM (app.py)  ── GUI tkinter dark + servidor HTTP local :8642
      │
      ├── parte 1 ──┐
      ├── parte 2   │  8 conexões HTTP paralelas (Range requests)
      ├── ...       │  cada parte salva em .cN.part com fsync a cada 16 MB
      └── parte 8 ──┘
      │
      ▼
montagem atômica: junta as partes → .tmp → fsync → renomeia p/ final
      │
      ▼
C:\Users\<voce>\Downloads\arquivo-final.rar   (100% íntegro)
```

### Camadas anti-corrompimento

| Camada | Proteção |
|---|---|
| `fsync` a cada 16 MB por parte | Se o PC reiniciar, o SO não "perde" bytes que estavam só em memória |
| Validação por parte | Antes de montar, confere se cada parte tem o tamanho exato do seu Range |
| Montagem atômica | O final é montado em `.tmp` → `fsync` → **renomeado**. Só existe "arquivo final" quando ele já está íntegro |
| Partes apagadas por último | Os `.cN.part` só são removidos **depois** do arquivo final confirmado no disco |
| Auto-retomada ao iniciar | O app varre `state/` no boot e ressuscita sozinho downloads pendentes |
| Renovação de URL | URLs com token de sessão (gofile etc.) que expiram: o worker re-resolve o redirect para pegar token novo (HTTP 403/410/419/429) |
| Retry automático | Queda de rede: cada parte reconecta a cada 5s, sempre do último byte |

---

## Instalação

### Requisitos
- **Windows 10/11**
- **Python 3.10+** — [python.org/downloads](https://www.python.org/downloads/) (marque "Add to PATH")
- Dependências Python (apenas 2, ambas leves):

```
pip install pystray pillow
```

### Passos

1. **Clone ou baixe** este repositório;

2. **Instale as dependências**:
   ```
   pip install pystray pillow
   ```

3. **(Opcional) Ajuste os caminhos** no topo do `app.py` — na maioria dos casos não precisa:
   - `DOWNLOAD_DIR`: pasta de destino (padrão: `~/Downloads`)
   - `MAX_PARTS`: conexões paralelas por arquivo (padrão: 8)
   - `MIN_BYTES_PER_PART`: tamanho mínimo por parte (padrão: 256 MB)

4. **Instale a extensão no Chrome**:
   - Abra `chrome://extensions`
   - Ative **Modo do desenvolvedor** (canto superior direito)
   - **Carregar sem compactação** → selecione a pasta `extension/`
   - No painel da extensão você pode mudar o limite de 2 GB

5. **Rode com o Windows**: copie/crie um atalho para `app.py` (com `pythonw.exe`)
   na pasta de inicialização:
   - `Win+R` → `shell:startup` → Enter
   - Crie um atalho apontando para:
     ```
     "C:\caminho\do\pythonw.exe" "C:\caminho\do\MiniDM\app.py"
     ```

---

## Uso

1. O MiniDM abre com o Windows (ícone na bandeja, perto do relógio);
2. Baixe qualquer coisa no Chrome normalmente;
3. Arquivos **maiores que 2 GB** são interceptados automaticamente:
   - notificação "Interceptado: X GB";
   - o Chrome cancela o download e o MiniDM assume;
4. Acompanhe na janela: barra geral, %, peso, velocidade e **as N partes com barra/velocidade individuais**;
5. Feche/minimize à vontade — fica na bandeja. Se o PC desligar no meio, ao ligar de novo **o download continua sozinho de onde parou**.

### Configurar limite de interceptação
Painel da extensão (ícone do MiniDM no Chrome → opções): limite em GB, padrão **2 GB**.

---

## Estrutura do projeto

```
MiniDM/
├── app.py              # tudo-em-um: downloader multi-parte + servidor + GUI
├── icon.png / minidm.ico
├── extension/          # extensão do Chrome (Manifest V3)
│   ├── manifest.json
│   ├── background.js   # intercepta downloads > limite e envia pro servidor
│   └── options.html    # painel: limite configurável + progresso
├── state/              # (gerado) estado de downloads pendentes (JSON)
├── logs/               # (gerado) minidm.log
└── start_minidm.bat    # inicializador opcional
```

### Como cada peça funciona

**`app.py`**
- `Download`: planeja os Ranges (divide o tamanho total em N partes), dispara
  uma thread por parte, cada uma gravando em `arquivo.cN.part`;
- `_chunk_stream`: abre conexão com `Range: bytes=X-Y`, lê em chunks de 1 MB,
  `fsync` a cada 16 MB;
- `_chunk_worker`: loop de retry — HTTP 403/410/419/429 dispara renovação de URL;
- `_assemble`: valida tamanhos → junta em `.tmp` → `fsync` → `os.replace` (atômico);
- `ThreadingHTTPServer` na porta **8642**: recebe a URL da extensão
  (`POST /add`), expõe progresso (`GET /status`);
- `App(tk.Tk)`: GUI dark com canvas rolável, cards por download, sub-barras
  indentadas por parte, ícone na taskbar (AppUserModelID) e tray (pystray).

**`extension/background.js`**
- Escuta `chrome.downloads.onCreated`, espera o Chrome descobrir o
  `totalBytes` (até 30 s);
- Se `totalBytes >= limite` (2 GB padrão): envia `url + cookies + referer`
  para `http://127.0.0.1:8642/add` e cancela o download do Chrome;
- Se o MiniDM não estiver rodando, **não cancela** — o Chrome baixa normal
  (nunca perde o download).

**`state/*.json`**
- `{url, file, ranges, headers}` por download pendente — é o que permite
  retomar após reboot sem depender do navegador.

---

## FAQ

**Funciona com qualquer site?**
Qualquer servidor HTTP que aceite `Range` (praticamente todos: gofile, SteamRIP,
GOG, GitHub releases, CDNs em geral). Servidor sem suporte a Range baixa em
conexão única, mas mantém a retomada por stream.

**E se o token da URL expirar enquanto baixa (gofile, etc.)?**
O worker detecta HTTP 403/410/419/429 e re-resolve a URL (segue redirects) para
pegar um token novo automaticamente.

**Posso pausar?**
Fechar a janela não cancela nada — pausa de fato só matando o processo, e mesmo
assim ele retoma ao reabrir. (Botão de pausa/resume está no roadmap.)

**Por que não torrent?**
Não precisa — funciona com links diretos HTTP/HTTPS de qualquer fonte.

---

## Licença

MIT — faça o que quiser, mantenha o aviso de copyright.
