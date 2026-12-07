import { mkdirSync, writeFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = dirname(fileURLToPath(import.meta.url));
const entry = resolve(__dirname, 'src/main.ts');
const outHtml = resolve(__dirname, '../../internal/mcp/ui/panel.html');

const buildResult = await Bun.build({
  entrypoints: [entry],
  target: 'browser',
  format: 'esm',
  minify: true,
});

if (!buildResult.success) {
  for (const log of buildResult.logs) {
    console.error(log);
  }
  process.exit(1);
}

const bundleText = await buildResult.outputs[0].text();
if (bundleText.includes('__require')) {
  console.error('Bundle contains unexpected __require reference');
  process.exit(1);
}
const safeScript = bundleText.replace(/<\/script/gi, '<\\/script');

const html = `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Delta Collaboration Panel</title>
  <style>
    :root {
      color-scheme: light dark;
      --bg: var(--color-background-primary, #0f1115);
      --card: var(--color-background-secondary, #171a21);
      --border: var(--color-border-primary, #2a2f3a);
      --text: var(--color-text-primary, #e6e8ee);
      --muted: var(--color-text-secondary, #9aa3b2);
      --accent: var(--color-text-info, #4c8dff);
      --ok: var(--color-text-success, #2ecc71);
      --warn: var(--color-text-warning, #f1c40f);
      --err: var(--color-text-danger, #e74c3c);
      --font: var(--font-sans, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif);
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      padding: 14px;
      background: var(--bg);
      color: var(--text);
      font-family: var(--font);
      font-size: 13px;
      line-height: 1.45;
    }
    header {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
      flex-wrap: wrap;
      padding-bottom: 10px;
      margin-bottom: 12px;
      border-bottom: 1px solid var(--border);
    }
    h1 { font-size: 15px; margin: 0; }
    h2 {
      font-size: 11px;
      text-transform: uppercase;
      letter-spacing: 0.05em;
      color: var(--muted);
      margin: 0 0 8px;
    }
    .grid {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(280px, 1fr));
      gap: 12px;
    }
    .card {
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 12px;
      margin-bottom: 12px;
    }
    .row {
      display: flex;
      align-items: center;
      gap: 8px;
      flex-wrap: wrap;
    }
    .between { justify-content: space-between; }
    .actions { margin-top: 8px; }
    .badge {
      font-size: 11px;
      padding: 2px 8px;
      border-radius: 999px;
      border: 1px solid var(--border);
      color: var(--muted);
    }
    .badge.ok { color: var(--ok); border-color: var(--ok); }
    .badge.warn { color: var(--warn); border-color: var(--warn); }
    .badge.err { color: var(--err); border-color: var(--err); }
    .banner {
      padding: 8px 10px;
      border-radius: 6px;
      border: 1px solid var(--border);
      background: var(--card);
      margin-bottom: 12px;
      font-size: 12px;
    }
    .banner.error { border-color: var(--err); color: var(--err); }
    .session {
      border: 1px solid var(--border);
      border-radius: 6px;
      padding: 10px;
      margin-bottom: 8px;
    }
    .session.current { border-color: var(--accent); }
    .session:last-child { margin-bottom: 0; }
    .mono { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 12px; word-break: break-all; }
    .muted { color: var(--muted); font-size: 12px; }
    .warn-text { color: var(--warn); font-size: 12px; margin-top: 4px; }
    .err-text { color: var(--err); font-size: 12px; margin-top: 4px; }
    input[type="text"] {
      flex: 1;
      min-width: 170px;
      padding: 6px 8px;
      border-radius: 6px;
      border: 1px solid var(--border);
      background: var(--bg);
      color: var(--text);
      font-size: 13px;
    }
    button {
      padding: 5px 10px;
      border-radius: 6px;
      border: 1px solid var(--border);
      background: var(--accent);
      color: #fff;
      font-size: 12px;
      cursor: pointer;
    }
    button:disabled { opacity: 0.6; cursor: not-allowed; }
    button.secondary {
      background: transparent;
      color: var(--text);
    }
  </style>
</head>
<body>
  <header>
    <div>
      <h1>Delta Collaboration</h1>
      <div class="muted" id="meta">Connecting...</div>
    </div>
    <div class="row">
      <span class="badge" id="auth-badge">Checking auth...</span>
      <button type="button" class="secondary" id="send-chat-btn" hidden>Send /delta status</button>
      <button type="button" class="secondary" id="refresh-btn">Refresh</button>
    </div>
  </header>

  <div id="banner" class="banner" hidden></div>

  <section id="current-section" class="card" hidden>
    <h2>Current Conversation</h2>
    <div id="current-body"></div>
  </section>

  <div class="grid">
    <section class="card">
      <h2>Active Sessions &amp; Worktrees</h2>
      <div id="sessions"><div class="muted">Loading sessions...</div></div>
    </section>

    <section class="card">
      <h2>Join Shared Thread</h2>
      <div class="row">
        <input id="join-link" type="text" placeholder="https://delta.dev/join/thread_..." />
        <button type="button" id="join-btn">Mount &amp; Prepare</button>
      </div>
      <div id="join-result" class="muted" style="margin-top:8px;"></div>
    </section>
  </div>

  <script type="module">${safeScript}</script>
</body>
</html>
`;

mkdirSync(dirname(outHtml), { recursive: true });
writeFileSync(outHtml, html, 'utf8');
console.log(`Built ${outHtml} (${Buffer.byteLength(html, 'utf8')} bytes)`);
