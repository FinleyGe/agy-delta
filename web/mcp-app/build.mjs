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
  <title>Delta</title>
  <style>
    :root {
      color-scheme: light dark;
      --bg: var(--color-background-primary, #0f1115);
      --card: var(--color-background-secondary, #171a21);
      --elevated: var(--color-background-tertiary, #1f2430);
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
      padding: 12px 12px 32px;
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
      gap: 8px;
      flex-wrap: wrap;
      padding-bottom: 10px;
      margin-bottom: 10px;
      border-bottom: 1px solid var(--border);
    }
    h1 { font-size: 15px; font-weight: 600; margin: 0; }
    h2 {
      font-size: 11px;
      text-transform: uppercase;
      letter-spacing: 0.05em;
      color: var(--muted);
      margin: 0 0 8px;
    }
    .card {
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 12px;
      margin-bottom: 10px;
    }
    .row {
      display: flex;
      align-items: center;
      gap: 6px;
      flex-wrap: wrap;
    }
    .between { justify-content: space-between; }
    .stack {
      display: flex;
      flex-direction: column;
      gap: 8px;
    }
    .field-row {
      display: flex;
      align-items: center;
      gap: 8px;
    }
    .field-label {
      font-size: 12px;
      color: var(--muted);
      min-width: 72px;
      flex-shrink: 0;
    }
    .pills {
      display: flex;
      align-items: center;
      gap: 4px;
      flex-wrap: wrap;
    }
    .badge, .pill {
      font-size: 10.5px;
      padding: 1px 7px;
      border-radius: 999px;
      border: 1px solid var(--border);
      color: var(--muted);
      white-space: nowrap;
      line-height: 1.4;
    }
    .badge.ok, .pill.ok { color: var(--ok); border-color: var(--ok); }
    .badge.accent, .pill.accent { color: var(--accent); border-color: var(--accent); }
    .badge.warn, .pill.warn { color: var(--warn); border-color: var(--warn); }
    .badge.err, .pill.err { color: var(--err); border-color: var(--err); }
    .status-dot {
      width: 7px;
      height: 7px;
      border-radius: 50%;
      background: var(--muted);
      display: inline-block;
      flex-shrink: 0;
    }
    .status-dot.ok { background: var(--ok); }
    .banner {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 8px;
      padding: 8px 10px;
      margin-bottom: 10px;
      border-radius: 6px;
      border: 1px solid var(--accent);
      background: var(--elevated);
      font-size: 12px;
    }
    .banner.error {
      border-color: var(--err);
      color: var(--err);
    }
    .icon-btn {
      background: transparent;
      border: none;
      color: inherit;
      padding: 2px 6px;
      font-size: 14px;
      cursor: pointer;
    }
    .divider {
      height: 1px;
      background: var(--border);
      margin: 10px 0;
    }
    .kv {
      display: grid;
      grid-template-columns: 80px 1fr;
      gap: 4px 8px;
      font-size: 12px;
    }
    .kv .k { color: var(--muted); }
    .kv .v { word-break: break-all; }
    .session-list {
      display: flex;
      flex-direction: column;
      gap: 6px;
    }
    .session-item {
      padding: 7px 9px;
      border: 1px solid var(--border);
      border-radius: 6px;
      background: var(--bg);
    }
    .mono { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 11.5px; word-break: break-all; }
    .muted { color: var(--muted); font-size: 12px; }
    .warn-text { color: var(--warn); font-size: 12px; }
    .err-text { color: var(--err); font-size: 12px; }
    input[type="text"], select {
      padding: 5px 8px;
      border-radius: 6px;
      border: 1px solid var(--border);
      background: var(--bg);
      color: var(--text);
      font-family: inherit;
      font-size: 12.5px;
    }
    input[type="text"] { flex: 1; min-width: 140px; }
    select { max-width: 180px; font-size: 12px; }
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
    button.secondary:hover:not(:disabled) { background: var(--elevated); }
    button.warn {
      background: transparent;
      color: var(--warn);
      border-color: var(--warn);
    }
    button.sm {
      padding: 3px 8px;
      font-size: 11.5px;
    }
    .result-box {
      margin-top: 8px;
      padding: 8px 10px;
      border-radius: 6px;
      border: 1px dashed var(--border);
      background: var(--bg);
    }
  </style>
</head>
<body>
  <header>
    <div>
      <h1>Delta</h1>
      <div class="muted" id="meta">Connecting...</div>
    </div>
    <div class="row">
      <select id="org-select" hidden title="Active Delta organization"></select>
      <span class="badge" id="auth-badge">Checking auth...</span>
      <button type="button" class="secondary sm" id="refresh-btn">Refresh</button>
    </div>
  </header>

  <div id="banner" class="banner" hidden>
    <span id="banner-text"></span>
    <button type="button" class="icon-btn" id="banner-close" title="Dismiss">&times;</button>
  </div>

  <main>
    <div id="session-root"></div>
    <div id="join-root"></div>
  </main>

  <script type="module">${safeScript}</script>
</body>
</html>
`;

mkdirSync(dirname(outHtml), { recursive: true });
writeFileSync(outHtml, html, 'utf8');
console.log(`Built ${outHtml} (${Buffer.byteLength(html, 'utf8')} bytes)`);
