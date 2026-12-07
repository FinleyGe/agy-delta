# agy-delta

Native Go plugin connecting **Antigravity CLI (`agy`)** and **Antigravity 2.0 Desktop** to **Delta (`delta.dev`)** for live session sharing, bidirectional teammate collaboration, subagent recording, and full Delta worktree management.

## Features

- **Zero-dependency single Go binary** (`plugin/bin/agy-delta`): sub-5ms hook cold start, immune to Desktop Electron `PATH` issues.
- **Host-only Delta execution**: All `delta` CLI calls execute inside the plugin daemon/MCP/hooks so Antigravity's terminal sandbox never blocks Delta access.
- **Full conversation & tool sync**: Incremental translation of `transcript_full.jsonl` / `transcript.jsonl` to Delta ACP v2 records (`user_message`, `agent_thought`, `agent_message`, `tool_call_update`, `state_update`), plus `delta thread capture start/stop` attribution on file edits.
- **Durable outbox & offline support**: Sequence-numbered local JSONL outbox with `recorded`/`duplicate`/`fenced` handling, transient retry backoff, and `.delta/settings.json` auto-sync (`manual` / `private` / `organization`).
- **Bidirectional collaboration**: `delta thread watch` daemon injects teammate messages/comments at `PreInvocation` and halts turns immediately at hook boundaries when `superseded` or `fenced`.
- **CLI join launcher (`agy-delta join <link>`)**: Mounts shared thread checkouts, launches `agy` inside the checkout, auto-binds on `SessionStart`, and cleanly sends `SIGTERM` on exit so Delta uploads remaining edits.
- **Desktop 2.0 Sidecar panel**: Real-time web panel (`sidecars/delta-panel`) showing active sessions, presence, remote watch events, and a join-helper UI.
- **Complete Delta Worktree management**: 25 MCP tools covering `worktree list/create/attach/detach/mount/diff/merge/separate`, `thread merge/fork/discard`, and `delta add`.

## Build & Validate

```bash
make build
make test
make validate
```

## Install

```bash
# 1. Install CLI binary (for `agy-delta join <link>` and `agy-delta doctor`)
make install-cli

# 2. Install Antigravity plugin (shared by both `agy` CLI and Antigravity 2.0 Desktop)
make install-plugin
```

Verify installation:

```bash
agy-delta doctor
agy plugin list
```

### Enable Desktop 2.0 Sidecar (Optional)

Add the plugin sidecar to `~/.gemini/config/config.json`:

```json
{
  "sidecars": {
    "delta/delta-panel": {
      "enabled": true
    }
  }
}
```

## Usage

- Inside Antigravity CLI or Desktop:
  - `/delta status` — view binding, sync queue, and attached worktrees
  - `/delta share` — share current conversation & checkout with your team or by email
  - `/delta setup` — configure `.delta/settings.json` automatic syncing for the repository
  - `/delta join <link>` — mount a shared thread's checkouts and show join instructions
  - `/delta worktree list|diff|merge|attach|detach|separate` — manage Delta worktrees
- From terminal (CLI join):
  - `agy-delta join https://delta.dev/join/thread_...`
