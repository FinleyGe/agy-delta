import {
  app,
  applyTheme,
  callTool,
  copyText,
  escapeHtml,
  parseResultPayload,
} from './api';
import type {
  AuthStatusPayload,
  CallToolResultLike,
  JoinPrepareResult,
  OrgItem,
  OrgListPayload,
  SessionBinding,
  SessionSummary,
  StateSnapshot,
  StatusPayload,
} from './types';

let currentStatus: StatusPayload | null = null;
let currentAuth: AuthStatusPayload | null = null;
let organizations: OrgItem[] = [];
let busyAction = false;
let showInviteForm = false;

let shareCwd = '';
let shareVisibility: 'organization' | 'private' = 'organization';
let shareEmails = '';
let inviteEmails = '';
let joinLink = '';
let joinResult: JoinPrepareResult | null = null;

const elMeta = document.getElementById('meta') as HTMLDivElement;
const elAuthBadge = document.getElementById('auth-badge') as HTMLSpanElement;
const elOrgSelect = document.getElementById('org-select') as HTMLSelectElement;
const elRefreshBtn = document.getElementById('refresh-btn') as HTMLButtonElement;
const elBanner = document.getElementById('banner') as HTMLDivElement;
const elBannerText = document.getElementById('banner-text') as HTMLSpanElement;
const elBannerClose = document.getElementById('banner-close') as HTMLButtonElement;
const elSessionRoot = document.getElementById('session-root') as HTMLDivElement;
const elJoinRoot = document.getElementById('join-root') as HTMLDivElement;

function showBanner(msg: string, isError = false): void {
  if (!msg) {
    elBanner.hidden = true;
    elBannerText.textContent = '';
    elBanner.className = 'banner';
    return;
  }
  elBanner.hidden = false;
  elBannerText.textContent = msg;
  elBanner.className = isError ? 'banner error' : 'banner';
}

window.addEventListener('error', (ev) => {
  showBanner(`Panel error: ${ev.message || String(ev.error || 'unknown')}`, true);
});

window.addEventListener('unhandledrejection', (ev) => {
  const reason = ev.reason instanceof Error ? ev.reason.message : String(ev.reason || 'unknown');
  showBanner(`Panel error: ${reason}`, true);
});

function getStateSnapshot(): StateSnapshot | null {
  return currentStatus?.state ?? currentStatus;
}

function getCurrentSummary(): SessionSummary | null {
  if (currentStatus?.bound && currentStatus.summary) {
    return currentStatus.summary;
  }
  return null;
}

function parseEmails(raw: string): string[] {
  return raw
    .split(/[,\s]+/)
    .map((s) => s.trim())
    .filter(Boolean);
}

function renderMountBadge(summary: SessionSummary, b: SessionBinding): string {
  const ext = summary.external_mount || b.external_mount;
  if (ext) {
    const by = summary.managed_by || b.external_managed_by || 'external';
    return `<span class="pill accent">external (${escapeHtml(by)})</span>`;
  }
  if (summary.mounted) {
    return '<span class="pill ok">mounted</span>';
  }
  return '<span class="pill">unmounted</span>';
}

function renderHeader(): void {
  if (currentAuth) {
    if (currentAuth.status === 'signed_in') {
      const login = currentAuth.account?.login || currentAuth.account?.account_id || 'signed in';
      elAuthBadge.textContent = login;
      elAuthBadge.className = 'badge ok';
    } else if (currentAuth.status) {
      elAuthBadge.textContent = currentAuth.status;
      elAuthBadge.className = 'badge warn';
    } else if (currentAuth.error) {
      elAuthBadge.textContent = 'Auth error';
      elAuthBadge.className = 'badge err';
    }
  }

  if (organizations.length > 0) {
    elOrgSelect.hidden = false;
    elOrgSelect.innerHTML = organizations
      .map(
        (org) =>
          `<option value="${escapeHtml(org.id)}"${org.current ? ' selected' : ''}>${escapeHtml(org.name || org.id)}</option>`,
      )
      .join('');
  } else {
    elOrgSelect.hidden = true;
  }

  const snap = getStateSnapshot();
  const activeCount = snap?.sessions?.length ?? 0;
  const parts = [
    snap?.pid ? `PID ${snap.pid}` : '',
    activeCount > 0 ? `${activeCount} active` : '',
    snap?.contract_error || '',
  ].filter(Boolean);
  elMeta.textContent = parts.join(' · ') || 'Connected';
}

function renderSessionCard(): void {
  const summary = getCurrentSummary();
  const snap = getStateSnapshot();
  const allSessions = snap?.sessions || [];

  if (!shareCwd) {
    const firstDir = allSessions.find((s) => s.binding?.checkout_dir)?.binding?.checkout_dir;
    if (firstDir) shareCwd = firstDir;
  }

  let currentHtml = '';
  if (summary && summary.binding) {
    const b = summary.binding;
    const convId = b.conversation_id || '';
    const isPrivate = (b.visibility || 'private') !== 'organization';
    const presenceNames = (summary.presence || [])
      .map((u) => u.name || u.user_id || '')
      .filter(Boolean);

    currentHtml = `
      <section class="card stack">
        <div class="row between">
          <div class="row">
            <span class="status-dot ${summary.watching ? 'ok' : ''}"></span>
            <strong>Current Session</strong>
          </div>
          <div class="pills">
            ${b.visibility ? `<span class="pill">${escapeHtml(b.visibility)}</span>` : ''}
            ${summary.watching ? '<span class="pill ok">watching</span>' : '<span class="pill">idle</span>'}
            ${renderMountBadge(summary, b)}
          </div>
        </div>

        <div class="kv">
          <div class="k">Thread</div>
          <div class="v mono">${escapeHtml(b.thread_id || '—')}</div>
          <div class="k">Sync</div>
          <div class="v">seq ${escapeHtml(b.next_sequence ?? 1)}${summary.pending_count ? ` · ${escapeHtml(summary.pending_count)} pending` : ' · up to date'}</div>
          ${b.checkout_dir ? `<div class="k">Checkout</div><div class="v mono">${escapeHtml(b.checkout_dir)}</div>` : ''}
          ${
            b.share_url
              ? `<div class="k">Share URL</div><div class="v mono">${escapeHtml(b.share_url)}</div>`
              : ''
          }
          ${
            presenceNames.length > 0
              ? `<div class="k">Presence</div><div class="v">${escapeHtml(presenceNames.join(', '))}</div>`
              : ''
          }
        </div>

        ${b.superseded ? '<div class="warn-text">Superseded: a teammate took over this Delta thread.</div>' : ''}
        ${
          b.reload_required
            ? `
          <div class="warn-text">Offline conflict (reload_required): preserve local edits with Fork or discard them to resume syncing.</div>
          <div class="row">
            <button type="button" class="secondary sm" data-action="fork" data-conv="${escapeHtml(convId)}" ${busyAction ? 'disabled' : ''}>Fork Thread</button>
            <button type="button" class="warn sm" data-action="discard" data-conv="${escapeHtml(convId)}" ${busyAction ? 'disabled' : ''}>Discard Offline Changes</button>
          </div>
        `
            : ''
        }
        ${b.last_error ? `<div class="err-text">${escapeHtml(b.last_error)}${b.last_error_advice ? ` — ${escapeHtml(b.last_error_advice)}` : ''}</div>` : ''}

        <div class="row">
          ${
            b.share_url
              ? `<button type="button" class="secondary sm" data-action="copy" data-text="${escapeHtml(b.share_url)}" data-label="Share URL">Copy Link</button>`
              : ''
          }
          ${
            isPrivate
              ? `<button type="button" class="sm" data-action="share-org" data-conv="${escapeHtml(convId)}" data-cwd="${escapeHtml(b.checkout_dir || '')}" ${busyAction ? 'disabled' : ''}>Share with Team</button>`
              : `<button type="button" class="secondary sm" data-action="unshare" data-conv="${escapeHtml(convId)}" ${busyAction ? 'disabled' : ''}>Make Private</button>`
          }
          <button type="button" class="secondary sm" data-action="toggle-invite" ${busyAction ? 'disabled' : ''}>Invite</button>
          <button type="button" class="secondary sm" data-action="sync" data-conv="${escapeHtml(convId)}" ${busyAction ? 'disabled' : ''}>Sync</button>
          <button type="button" class="warn sm" data-action="stop" data-conv="${escapeHtml(convId)}" ${busyAction ? 'disabled' : ''}>Stop Turn</button>
        </div>

        ${
          showInviteForm
            ? `
          <div class="divider"></div>
          <form id="invite-form" class="row" data-conv="${escapeHtml(convId)}">
            <input type="text" id="invite-emails" placeholder="teammate@company.com, ..." value="${escapeHtml(inviteEmails)}" />
            <button type="submit" class="sm" ${busyAction ? 'disabled' : ''}>Send Invite</button>
          </form>
        `
            : ''
        }
      </section>
    `;
  } else {
    currentHtml = `
      <section class="card stack">
        <div class="row between">
          <strong>Current Session</strong>
          <span class="pill">unbound</span>
        </div>
        <div class="muted">Share this conversation and its Git checkout to start syncing with Delta. Multi-worktree and thread-tree orchestration live in <span class="mono">delta-mux</span>.</div>
        <form id="share-form" class="stack">
          <div class="field-row">
            <label class="field-label" for="share-cwd">Checkout</label>
            <input type="text" id="share-cwd" placeholder="/path/to/git/repo" value="${escapeHtml(shareCwd)}" required />
          </div>
          <div class="field-row">
            <label class="field-label" for="share-vis">Visibility</label>
            <select id="share-vis">
              <option value="organization"${shareVisibility === 'organization' ? ' selected' : ''}>Organization (team)</option>
              <option value="private"${shareVisibility === 'private' ? ' selected' : ''}>Private sync</option>
            </select>
          </div>
          <div class="field-row">
            <label class="field-label" for="share-emails">Invite</label>
            <input type="text" id="share-emails" placeholder="Optional emails (comma-separated)" value="${escapeHtml(shareEmails)}" />
          </div>
          <div class="row">
            <button type="submit" class="sm" ${busyAction ? 'disabled' : ''}>Share Session</button>
          </div>
        </form>
      </section>
    `;
  }

  const currentConvId = summary?.binding?.conversation_id || '';
  const otherSessions = allSessions.filter(
    (s) => s.binding?.conversation_id && s.binding.conversation_id !== currentConvId,
  );
  const othersHtml =
    otherSessions.length > 0
      ? `
    <section class="card">
      <h2>Other Active Sessions (${otherSessions.length})</h2>
      <div class="session-list">
        ${otherSessions
          .map((s) => {
            const b = s.binding || ({} as SessionBinding);
            return `
              <div class="session-item">
                <div class="row between">
                  <div class="row">
                    <span class="status-dot ${s.watching ? 'ok' : ''}"></span>
                    <span class="mono">${escapeHtml(b.thread_id || b.conversation_id)}</span>
                  </div>
                  <div class="pills">
                    ${b.visibility ? `<span class="pill">${escapeHtml(b.visibility)}</span>` : ''}
                    ${renderMountBadge(s, b)}
                  </div>
                </div>
                ${b.checkout_dir ? `<div class="muted mono">${escapeHtml(b.checkout_dir)}</div>` : ''}
              </div>
            `;
          })
          .join('')}
      </div>
    </section>
  `
      : '';

  elSessionRoot.innerHTML = currentHtml + othersHtml;
}

function renderJoinCard(): void {
  const resultHtml = joinResult
    ? `
    <div class="result-box stack">
      <div class="kv">
        <div class="k">Thread</div>
        <div class="v mono">${escapeHtml(joinResult.thread_id || '—')}</div>
        <div class="k">Directory</div>
        <div class="v mono">${escapeHtml(joinResult.directory || '—')}</div>
      </div>
      <div class="row">
        ${
          joinResult.directory
            ? `<button type="button" class="secondary sm" data-action="copy" data-text="${escapeHtml(joinResult.directory)}" data-label="Mounted directory">Copy Directory</button>`
            : ''
        }
        ${
          joinResult.cli_hint
            ? `<button type="button" class="secondary sm" data-action="copy" data-text="${escapeHtml(joinResult.cli_hint)}" data-label="CLI command">Copy CLI Command</button>`
            : ''
        }
      </div>
    </div>
  `
    : '';

  elJoinRoot.innerHTML = `
    <section class="card">
      <h2>Join Shared Thread</h2>
      <form id="join-form" class="row">
        <input type="text" id="join-link" placeholder="https://delta.dev/join/thread_... or thread ID" value="${escapeHtml(joinLink)}" required />
        <button type="submit" class="sm" ${busyAction ? 'disabled' : ''}>Prepare Join</button>
      </form>
      ${resultHtml}
    </section>
  `;
}

function renderAll(): void {
  renderHeader();
  renderSessionCard();
  renderJoinCard();
}

async function refreshStatus(): Promise<void> {
  try {
    currentStatus = await callTool<StatusPayload>('delta_status', {});
    renderAll();
  } catch (err) {
    showBanner(err instanceof Error ? err.message : String(err), true);
  }
}

async function refreshAll(): Promise<void> {
  const [statusRes, authRes, orgRes] = await Promise.allSettled([
    callTool<StatusPayload>('delta_status', {}),
    callTool<AuthStatusPayload>('delta_auth_status', {}),
    callTool<OrgListPayload>('delta_org_list', {}),
  ]);
  if (statusRes.status === 'fulfilled') {
    currentStatus = statusRes.value;
  } else {
    showBanner(statusRes.reason instanceof Error ? statusRes.reason.message : String(statusRes.reason), true);
  }
  if (authRes.status === 'fulfilled') {
    currentAuth = authRes.value;
  }
  if (orgRes.status === 'fulfilled') {
    organizations = Array.isArray(orgRes.value?.organizations) ? orgRes.value.organizations : [];
  }
  renderAll();
}

async function runAction(fn: () => Promise<void>): Promise<void> {
  if (busyAction) return;
  busyAction = true;
  renderAll();
  try {
    await fn();
  } catch (err) {
    showBanner(err instanceof Error ? err.message : String(err), true);
  } finally {
    busyAction = false;
    renderAll();
  }
}

elBannerClose.addEventListener('click', () => showBanner(''));
elRefreshBtn.addEventListener('click', () => void refreshAll());

elOrgSelect.addEventListener('change', () => {
  const orgId = elOrgSelect.value;
  if (!orgId) return;
  void runAction(async () => {
    await callTool('delta_org_switch', { organization_id: orgId });
    showBanner('Switched active Delta organization.');
    await refreshAll();
  });
});

document.addEventListener('click', (ev) => {
  const btn = (ev.target as HTMLElement | null)?.closest<HTMLButtonElement>('button[data-action]');
  if (!btn) return;
  const action = btn.dataset.action;
  const convId = btn.dataset.conv || undefined;

  switch (action) {
    case 'copy': {
      const text = btn.dataset.text || '';
      const label = btn.dataset.label || 'Text';
      void copyText(text).then((ok) => {
        showBanner(ok ? `Copied ${label}.` : `Copy manually: ${text}`, !ok);
      });
      break;
    }
    case 'toggle-invite':
      showInviteForm = !showInviteForm;
      renderSessionCard();
      break;
    case 'share-org': {
      const cwd = btn.dataset.cwd || shareCwd;
      void runAction(async () => {
        await callTool('delta_share', {
          ...(convId ? { conversation_id: convId } : {}),
          cwd,
          visibility: 'organization',
        });
        showBanner('Shared session with organization.');
        await refreshStatus();
      });
      break;
    }
    case 'unshare':
      void runAction(async () => {
        await callTool('delta_unshare', convId ? { conversation_id: convId } : {});
        showBanner('Thread set to private.');
        await refreshStatus();
      });
      break;
    case 'sync':
      void runAction(async () => {
        const res = await callTool<{ count?: number }>('delta_sync', convId ? { conversation_id: convId } : {});
        showBanner(`Synced (${res.count ?? 0} remote update(s) pulled).`);
        await refreshStatus();
      });
      break;
    case 'stop':
      void runAction(async () => {
        await callTool('delta_stop_turn', convId ? { conversation_id: convId } : {});
        showBanner('Requested turn stop.');
        await refreshStatus();
      });
      break;
    case 'fork':
      void runAction(async () => {
        const res = await callTool<{ thread_id?: string }>('delta_thread_fork', convId ? { conversation_id: convId } : {});
        showBanner(`Forked thread: ${res.thread_id || 'created'}.`);
        await refreshStatus();
      });
      break;
    case 'discard':
      void runAction(async () => {
        await callTool('delta_thread_discard', {
          ...(convId ? { conversation_id: convId } : {}),
          force: true,
        });
        showBanner('Discarded conflicted offline changes and resumed syncing.');
        await refreshStatus();
      });
      break;
  }
});

document.addEventListener('input', (ev) => {
  const target = ev.target as HTMLInputElement | HTMLSelectElement | null;
  if (!target) return;
  if (target.id === 'share-cwd') shareCwd = target.value;
  if (target.id === 'share-vis') shareVisibility = target.value === 'private' ? 'private' : 'organization';
  if (target.id === 'share-emails') shareEmails = target.value;
  if (target.id === 'invite-emails') inviteEmails = target.value;
  if (target.id === 'join-link') joinLink = target.value;
});

document.addEventListener('submit', (ev) => {
  const form = ev.target as HTMLFormElement | null;
  if (!form) return;
  ev.preventDefault();

  if (form.id === 'share-form') {
    const cwd = shareCwd.trim();
    if (!cwd) {
      showBanner('Checkout directory is required.', true);
      return;
    }
    const emails = parseEmails(shareEmails);
    void runAction(async () => {
      await callTool('delta_share', {
        cwd,
        visibility: shareVisibility,
        ...(emails.length > 0 ? { emails } : {}),
      });
      shareEmails = '';
      showBanner('Session shared to Delta.');
      await refreshStatus();
    });
    return;
  }

  if (form.id === 'invite-form') {
    const emails = parseEmails(inviteEmails);
    if (emails.length === 0) {
      showBanner('Enter at least one email address.', true);
      return;
    }
    const convId = form.dataset.conv || undefined;
    void runAction(async () => {
      await callTool('delta_invite', {
        ...(convId ? { conversation_id: convId } : {}),
        emails,
      });
      inviteEmails = '';
      showInviteForm = false;
      showBanner(`Invited ${emails.join(', ')}.`);
      await refreshStatus();
    });
    return;
  }

  if (form.id === 'join-form') {
    const link = joinLink.trim();
    if (!link) return;
    void runAction(async () => {
      joinResult = await callTool<JoinPrepareResult>('delta_join_prepare', { link });
      showBanner('Prepared join checkout.');
    });
  }
});

app.onhostcontextchanged = (ctx) => {
  applyTheme(ctx);
};

app.ontoolresult = (result) => {
  const parsed = parseResultPayload<StatusPayload>(result as CallToolResultLike);
  if (parsed && (typeof parsed.bound === 'boolean' || Array.isArray(parsed.sessions))) {
    currentStatus = parsed;
    renderAll();
  }
};

async function init(): Promise<void> {
  try {
    await app.connect();
    applyTheme(app.getHostContext());
    await refreshAll();
  } catch (err) {
    showBanner(err instanceof Error ? err.message : String(err), true);
  }
}

void init();
