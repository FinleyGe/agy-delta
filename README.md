# agy-delta

Native Go **Antigravity ↔ Delta conversation bridge plugin** connecting **Antigravity CLI (`agy`)** and **Antigravity Desktop** to **Delta (`delta.dev`)** for live session sharing, transcript & tool recording, and bidirectional teammate collaboration.

> **Scope boundary:** `agy-delta` focuses strictly on the Antigravity ↔ Delta session bridge (analogous to Claude Code's Delta integration). Global worktree/thread-tree orchestration, multi-chat launching, diff/merge workflows, and terminal multiplexing live in **`delta-mux`**.

## Features

- **Zero-dependency single Go binary** (`plugin/bin/agy-delta`): sub-5ms hook cold start, immune to Desktop Electron `PATH` issues.
- **Host-only Delta execution**: All `delta` CLI calls execute inside the plugin daemon/MCP/hooks so Antigravity's terminal sandbox never blocks Delta access.
- **Full conversation & tool sync**: Incremental translation of `transcript_full.jsonl` / `transcript.jsonl` to Delta ACP v2 records (`user_message`, `agent_thought`, `agent_message`, `tool_call_update`, `state_update`), plus `delta thread capture start/stop` attribution on file edits and automatic subagent child-thread binding.
- **Durable outbox & offline support**: Sequence-numbered local JSONL outbox with `recorded`/`duplicate`/`fenced` handling, transient retry backoff, and `.delta/settings.json` auto-sync (`manual` / `private` / `organization`).
- **Bidirectional collaboration**: `delta thread watch` injects teammate messages/comments at `PreInvocation` and halts turns immediately at hook boundaries when `superseded` or `fenced`.
- **`delta-mux` Attach Mode (external mount reuse)**: When `agy` runs inside a `delta-mux` Zellij tab (`WT_THREAD_ID` + `DELTA_MUX_MANAGED_MOUNT=1`, plus optional `WT_WORKTREE_REF`, `WT_DIR`, `DELTA_MUX_NODE_ID`), `agy-delta` automatically binds directly to `WT_THREAD_ID`, skips `delta thread create` / `worktree create` / `thread mount`, records transcript & tool attribution, watches for collaborator signals, and never unmounts the externally managed checkout on `SessionEnd` or daemon shutdown. Multiple sequential `agy` sessions in the same `delta-mux` worktree each bind cleanly under their own conversation ID.
- **CLI join launcher (`agy-delta join <link>`)**: Mounts shared thread checkouts, launches `agy` inside the checkout, auto-binds on `SessionStart`, and cleanly sends `SIGTERM` on exit so Delta uploads remaining edits.
- **Single-view MCP App panel (`ui://delta/panel.html`)**: Clean Current Session & Collaboration Card embedded in `agy-delta` (organization switcher, current session binding/sync/mount status, Share/Unshare/Invite/Sync/Stop controls, and Join link form).

## MCP Tools (14)

- **Session & Collaboration (12):** `delta_status`, `delta_auth_status`, `delta_org_list`, `delta_org_switch`, `delta_share`, `delta_unshare`, `delta_invite`, `delta_setup`, `delta_sync`, `delta_stop_turn`, `delta_read_history`, `delta_join_prepare`
- **Offline Conflict Recovery (2, for `reload_required`):** `delta_thread_fork`, `delta_thread_discard`

## Build & Validate

```bash
make build      # builds web/mcp-app -> internal/mcp/ui/panel.html, then compiles plugin/bin/agy-delta
make test
make validate
```

## Install

```bash
# 1. Install CLI binary (for `agy-delta join <link>` and `agy-delta doctor`)
make install-cli

# 2. Install Antigravity plugin (shared by both `agy` CLI and Antigravity Desktop)
make install-plugin
```

Verify installation:

```bash
agy-delta doctor
agy plugin list
```

## Usage

- Inside Antigravity CLI or Desktop:
  - `/delta status` — view binding, sync queue, mount ownership (`external_mount` / `managed_by`), and open the collaboration card
  - `/delta share` — share current conversation & checkout with your team or by email
  - `/delta unshare` — make the current thread private while continuing sync
  - `/delta invite <email...>` — invite teammates to the current thread
  - `/delta setup` — configure `.delta/settings.json` automatic syncing for the repository
  - `/delta sync` — pull unread teammate messages/comments and flush the outbox
  - `/delta stop` — stop the currently running turn on the Delta thread
  - `/delta join <link>` — mount a shared thread's checkouts and show join instructions
  - `/delta org list|switch <id>` — inspect or switch active Delta organization
- From terminal (CLI join):
  - `agy-delta join https://delta.dev/join/thread_...`
