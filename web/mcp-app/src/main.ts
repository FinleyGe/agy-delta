import {
  App,
  applyDocumentTheme,
  applyHostStyleVariables,
  type McpUiHostContext,
} from '@modelcontextprotocol/ext-apps';

interface SessionBinding {
  conversation_id: string;
  thread_id?: string;
  share_url?: string;
  visibility?: string;
  checkout_dir?: string;
  mount_mode?: string;
  next_sequence?: number;
  superseded?: boolean;
  reload_required?: boolean;
  last_error?: string;
  last_error_advice?: string;
}

interface ThreadUser {
  user_id?: string;
  name?: string;
}

interface WatchWorktree {
  name?: string;
  reference?: string;
}

interface SessionSummary {
  binding?: SessionBinding;
  pending_count?: number;
  watching?: boolean;
  mounted?: boolean;
  presence?: ThreadUser[];
  worktrees?: WatchWorktree[];
}

interface StateSnapshot {
  pid?: number;
  data_dir?: string;
  delta_bin?: string;
  contract_error?: string;
  sessions?: SessionSummary[];
}

interface StatusPayload extends StateSnapshot {
  bound?: boolean;
  summary?: SessionSummary;
  state?: StateSnapshot;
}

interface AuthStatusPayload {
  status?: string;
  account?: {
    login?: string;
    account_id?: string;
  };
  error?: string;
}

interface CallToolResultLike {
  isError?: boolean;
  structuredContent?: Record<string, unknown>;
  content?: Array<{ type?: string; text?: string }>;
}

const app = new App({ name: 'Delta', version: '0.1.0' }, {});

let currentStatus: StatusPayload | null = null;
let currentAuth: AuthStatusPayload | null = null;
let lastErrorMsg = '';
let inFlight = false;
let canSendMessage = false;

const elMeta = document.getElementById('meta') as HTMLDivElement;
const elAuthBadge = document.getElementById('auth-badge') as HTMLSpanElement;
const elSendChatBtn = document.getElementById('send-chat-btn') as HTMLButtonElement;
const elRefreshBtn = document.getElementById('refresh-btn') as HTMLButtonElement;
const elCurrentSection = document.getElementById('current-section') as HTMLElement;
const elCurrentBody = document.getElementById('current-body') as HTMLDivElement;
const elSessionsEl = document.getElementById('sessions') as HTMLDivElement;
const elJoinInput = document.getElementById('join-link') as HTMLInputElement;
const elJoinBtn = document.getElementById('join-btn') as HTMLButtonElement;
const elJoinResult = document.getElementById('join-result') as HTMLDivElement;
const elBanner = document.getElementById('banner') as HTMLDivElement;

function applyTheme(ctx?: McpUiHostContext): void {
  if (!ctx) return;
  if (ctx.theme) {
    applyDocumentTheme(ctx.theme);
  }
  if (ctx.styles?.variables) {
    applyHostStyleVariables(ctx.styles.variables);
  }
}

function escapeHtml(s: unknown): string {
  return String(s ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

function parseResultPayload<T>(res: CallToolResultLike | undefined): T | null {
  if (!res) return null;
  if (res.structuredContent && typeof res.structuredContent === 'object') {
    return res.structuredContent as unknown as T;
  }
  const text = res.content?.find((c) => typeof c.text === 'string')?.text;
  if (!text) return null;
  try {
    return JSON.parse(text) as T;
  } catch {
    return null;
  }
}

function extractTextError(res: CallToolResultLike | undefined): string {
  const text = res?.content?.find((c) => typeof c.text === 'string')?.text;
  return text || 'Tool call failed';
}

function showBanner(msg: string, isError = false): void {
  if (!msg) {
    elBanner.hidden = true;
    elBanner.textContent = '';
    elBanner.className = 'banner';
    return;
  }
  elBanner.hidden = false;
  elBanner.textContent = msg;
  elBanner.className = isError ? 'banner error' : 'banner';
}

window.addEventListener('error', (ev) => {
  showBanner(`Panel error: ${ev.message || String(ev.error || 'unknown')}`, true);
});

window.addEventListener('unhandledrejection', (ev) => {
  const reason = ev.reason instanceof Error ? ev.reason.message : String(ev.reason || 'unknown');
  showBanner(`Panel error: ${reason}`, true);
});

function render(): void {
  if (currentAuth) {
    if (currentAuth.status === 'signed_in') {
      const login = currentAuth.account?.login || currentAuth.account?.account_id || 'signed in';
      elAuthBadge.textContent = `Delta: ${login}`;
      elAuthBadge.className = 'badge ok';
    } else if (currentAuth.status) {
      elAuthBadge.textContent = `Delta: ${currentAuth.status}`;
      elAuthBadge.className = 'badge warn';
    } else if (currentAuth.error) {
      elAuthBadge.textContent = 'Auth error';
      elAuthBadge.className = 'badge err';
    }
  }

  const stateSnap: StateSnapshot | null = currentStatus?.state ?? currentStatus;
  if (stateSnap && (stateSnap.pid || stateSnap.delta_bin || stateSnap.contract_error)) {
    const parts = [
      stateSnap.pid ? `PID ${stateSnap.pid}` : '',
      stateSnap.delta_bin ? `CLI ${stateSnap.delta_bin}` : 'delta CLI not found',
      stateSnap.contract_error ? stateSnap.contract_error : '',
    ].filter(Boolean);
    elMeta.textContent = parts.join(' · ');
  } else if (!lastErrorMsg) {
    elMeta.textContent = 'Connected via MCP App';
  }

  if (lastErrorMsg) {
    showBanner(lastErrorMsg, true);
  } else {
    showBanner('');
  }

  // Current conversation highlight when scoped status was pushed by host
  if (currentStatus?.bound && currentStatus.summary) {
    elCurrentSection.hidden = false;
    elCurrentBody.innerHTML = renderSessionCard(currentStatus.summary, true);
  } else {
    elCurrentSection.hidden = true;
    elCurrentBody.innerHTML = '';
  }

  const sessions = stateSnap?.sessions ?? [];
  if (!sessions.length) {
    elSessionsEl.innerHTML =
      '<div class="muted">No active Delta-bound conversations. Use /delta share in a session or join a shared thread below.</div>';
  } else {
    elSessionsEl.innerHTML = sessions.map((s) => renderSessionCard(s, false)).join('');
  }
}

function renderSessionCard(s: SessionSummary, isCurrent: boolean): string {
  const b = s.binding || ({} as SessionBinding);
  const convId = b.conversation_id || '';
  const presence =
    (s.presence || [])
      .map((u) => u.name || u.user_id || 'Collaborator')
      .filter(Boolean)
      .join(', ') || 'none';
  const wts =
    (s.worktrees || [])
      .map((w) => `${w.name || 'worktree'} (${w.reference || ''})`)
      .join(', ') ||
    b.checkout_dir ||
    'none';
  const badgeText = b.visibility || b.mount_mode || 'local';

  return `
    <div class="session${isCurrent ? ' current' : ''}">
      <div class="row between">
        <strong>${escapeHtml(b.thread_id || 'unbound')}</strong>
        <span class="badge">${escapeHtml(badgeText)}</span>
      </div>
      <div class="mono muted">conv: ${escapeHtml(convId)} · seq: ${b.next_sequence ?? 1} · pending: ${s.pending_count ?? 0}</div>
      <div class="muted">watch: ${s.watching ? 'active' : 'off'} · mount: ${s.mounted ? 'active' : 'off'} · presence: ${escapeHtml(presence)}</div>
      <div class="muted">worktrees: ${escapeHtml(wts)}</div>
      ${b.superseded ? '<div class="warn-text">Superseded: a teammate took over this thread.</div>' : ''}
      ${b.reload_required ? '<div class="warn-text">Conflict (reload_required): use delta_thread_fork or delta_thread_discard.</div>' : ''}
      ${b.last_error ? `<div class="err-text">${escapeHtml(b.last_error)}</div>` : ''}
      <div class="row actions">
        ${
          b.share_url
            ? `<button type="button" class="secondary" data-action="copy" data-url="${escapeHtml(b.share_url)}">Copy Link</button>`
            : ''
        }
        <button type="button" class="secondary" data-action="sync" data-conv="${escapeHtml(convId)}">Sync</button>
        <button type="button" class="secondary" data-action="stop" data-conv="${escapeHtml(convId)}">Stop Turn</button>
        <button type="button" class="secondary" data-action="unshare" data-conv="${escapeHtml(convId)}">Make Private</button>
      </div>
    </div>
  `;
}

async function callTool<T>(name: string, args: Record<string, unknown> = {}): Promise<T> {
  const res = (await app.callServerTool({ name, arguments: args })) as CallToolResultLike;
  if (res?.isError) {
    throw new Error(extractTextError(res));
  }
  const parsed = parseResultPayload<T>(res);
  if (parsed === null) {
    throw new Error(`Unexpected response from ${name}`);
  }
  return parsed;
}

async function refreshAll(includeAuth = false): Promise<void> {
  if (inFlight) return;
  inFlight = true;
  try {
    const status = await callTool<StatusPayload>('delta_status', { all: true });
    // Preserve scoped current conversation summary if we already had one and latest call was global.
    if (currentStatus?.bound && currentStatus.summary && !status.bound) {
      currentStatus = {
        ...currentStatus,
        state: status,
      };
    } else {
      currentStatus = status;
    }
    if (includeAuth) {
      try {
        currentAuth = await callTool<AuthStatusPayload>('delta_auth_status', {});
      } catch (authErr) {
        currentAuth = { error: authErr instanceof Error ? authErr.message : String(authErr) };
      }
    }
    lastErrorMsg = '';
  } catch (err) {
    lastErrorMsg = err instanceof Error ? err.message : String(err);
  } finally {
    inFlight = false;
    render();
  }
}

async function handleSessionAction(action: string, target: HTMLElement): Promise<void> {
  const convId = target.dataset.conv || '';
  if (action === 'copy') {
    const url = target.dataset.url || '';
    if (!url) return;
    try {
      if (navigator.clipboard?.writeText) {
        await navigator.clipboard.writeText(url);
        showBanner('Share link copied to clipboard.');
      } else {
        showBanner(`Share URL: ${url}`);
      }
    } catch {
      showBanner(`Share URL: ${url}`);
    }
    return;
  }

  if (!convId) return;
  try {
    if (action === 'sync') {
      await callTool('delta_sync_remote', { conversation_id: convId });
      showBanner(`Synced conversation ${convId}.`);
    } else if (action === 'stop') {
      await callTool('delta_stop_turn', { conversation_id: convId });
      showBanner(`Requested turn stop for ${convId}.`);
    } else if (action === 'unshare') {
      await callTool('delta_unshare', { conversation_id: convId });
      showBanner(`Updated ${convId} to private.`);
    }
    await refreshAll(false);
  } catch (err) {
    showBanner(err instanceof Error ? err.message : String(err), true);
  }
}

async function handleJoin(): Promise<void> {
  const link = elJoinInput.value.trim();
  if (!link) return;
  elJoinBtn.disabled = true;
  elJoinResult.textContent = 'Mounting thread worktrees...';
  try {
    const data = await callTool<{
      thread_id?: string;
      directory?: string;
      cli_hint?: string;
    }>('delta_join_prepare', { link });
    elJoinResult.innerHTML = `Mounted <span class="mono">${escapeHtml(data.thread_id || '')}</span> at <span class="mono">${escapeHtml(data.directory || '')}</span>. Open this folder as a workspace in Antigravity, or run <span class="mono">${escapeHtml(data.cli_hint || '')}</span>.`;
    await refreshAll(false);
  } catch (err) {
    elJoinResult.textContent = `Error: ${err instanceof Error ? err.message : String(err)}`;
  } finally {
    elJoinBtn.disabled = false;
  }
}

document.addEventListener('click', (ev) => {
  const target = (ev.target as HTMLElement | null)?.closest('button[data-action]') as HTMLElement | null;
  if (!target) return;
  const action = target.dataset.action || '';
  void handleSessionAction(action, target);
});

elRefreshBtn.addEventListener('click', () => {
  void refreshAll(true);
});

elJoinBtn.addEventListener('click', () => {
  void handleJoin();
});

elSendChatBtn.addEventListener('click', async () => {
  if (!canSendMessage) return;
  try {
    await app.sendMessage({
      role: 'user',
      content: [{ type: 'text', text: '/delta status' }],
    });
  } catch (err) {
    showBanner(err instanceof Error ? err.message : String(err), true);
  }
});

// Register handlers BEFORE connect() so no initial notification is missed.
app.ontoolinput = () => {
  elMeta.textContent = 'Loading Delta status...';
};

app.ontoolresult = (result) => {
  const payload = parseResultPayload<StatusPayload>(result as CallToolResultLike);
  if (payload) {
    currentStatus = payload;
    lastErrorMsg = '';
    render();
  }
};

app.onhostcontextchanged = (ctx) => {
  applyTheme(ctx);
};

async function init(): Promise<void> {
  try {
    await app.connect();
    applyTheme(app.getHostContext());
    canSendMessage = Boolean(app.getHostCapabilities()?.message);
    elSendChatBtn.hidden = !canSendMessage;

    await refreshAll(true);

    document.addEventListener('visibilitychange', () => {
      if (document.visibilityState === 'visible') {
        void refreshAll(false);
      }
    });

    setInterval(() => {
      if (document.visibilityState === 'visible') {
        void refreshAll(false);
      }
    }, 5000);
  } catch (err) {
    lastErrorMsg = `MCP App connection failed: ${err instanceof Error ? err.message : String(err)}`;
    render();
  }
}

void init();
