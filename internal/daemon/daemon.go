package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/finleyge/agy-delta/internal/agy"
	"github.com/finleyge/agy-delta/internal/delta"
	"github.com/finleyge/agy-delta/internal/policy"
	"github.com/finleyge/agy-delta/internal/protocol"
	"github.com/finleyge/agy-delta/internal/store"
	"github.com/finleyge/agy-delta/internal/transcript"
)

// Daemon multiplexes Delta recording, watching, mounting, and worktree operations across
// all active Antigravity CLI and Desktop conversations.
type Daemon struct {
	ctx    context.Context
	cancel context.CancelFunc

	store       *store.Store
	deltaClient *delta.Client
	agyClient   *agy.Client
	socketPath  string
	contractErr string
	idleTTL     time.Duration

	mu       sync.Mutex
	sessions map[string]*SessionRuntime

	sseMu   sync.Mutex
	sseSubs map[chan []byte]struct{}
}

// Config configures a Daemon instance.
type Config struct {
	DataDir     string
	DeltaClient *delta.Client
	AgyClient   *agy.Client
	IdleTTL     time.Duration
}

// New constructs a Daemon and loads any persisted active sessions.
func New(cfg Config) (*Daemon, error) {
	st, err := store.New(cfg.DataDir)
	if err != nil {
		return nil, err
	}
	dc := cfg.DeltaClient
	var contractErr string
	if dc == nil {
		dc, err = delta.NewClient("")
		if err != nil {
			contractErr = err.Error()
		}
	}
	if dc != nil && contractErr == "" {
		cctx, ccancel := context.WithTimeout(context.Background(), 3*time.Second)
		contract, cErr := dc.Contract(cctx)
		ccancel()
		if cErr != nil {
			contractErr = cErr.Error()
		} else if vErr := delta.ValidateContract(contract); vErr != nil {
			contractErr = vErr.Error()
		}
	}
	ac := cfg.AgyClient
	if ac == nil {
		ac = agy.NewClientFromEnv()
	}
	ttl := cfg.IdleTTL
	if ttl <= 0 {
		ttl = 30 * time.Minute
	}

	ctx, cancel := context.WithCancel(context.Background())
	d := &Daemon{
		ctx:         ctx,
		cancel:      cancel,
		store:       st,
		deltaClient: dc,
		agyClient:   ac,
		socketPath:  store.SocketPath(st.DataDir()),
		contractErr: contractErr,
		idleTTL:     ttl,
		sessions:    make(map[string]*SessionRuntime),
		sseSubs:     make(map[chan []byte]struct{}),
	}
	return d, nil
}

// SocketPath returns the Unix domain socket path the daemon listens on.
func (d *Daemon) SocketPath() string {
	return d.socketPath
}

// Serve binds the Unix socket and serves HTTP IPC until ctx is cancelled.
func (d *Daemon) Serve(ctx context.Context) error {
	_ = os.Remove(d.socketPath)
	if err := os.MkdirAll(filepath.Dir(d.socketPath), 0755); err != nil {
		return err
	}
	ln, err := net.Listen("unix", d.socketPath)
	if err != nil {
		return fmt.Errorf("listen unix %s: %w", d.socketPath, err)
	}
	_ = os.Chmod(d.socketPath, 0600)

	pidPath := filepath.Join(d.store.DataDir(), "daemon.pid")
	_ = os.WriteFile(pidPath, []byte(fmt.Sprintf("%d\n", os.Getpid())), 0600)
	defer func() {
		_ = os.Remove(pidPath)
		_ = os.Remove(d.socketPath)
	}()

	srv := &http.Server{Handler: d.Handler()}

	// Restore persisted sessions whose owner PID is still alive (or Desktop sessions updated recently).
	if saved, err := d.store.ListSessions(); err == nil {
		for _, sb := range saved {
			if sb.ThreadID == "" {
				continue
			}
			if sb.OwnerPID > 0 && !IsPIDAlive(sb.OwnerPID) {
				continue
			}
			if sb.OwnerPID == 0 && time.Since(sb.LastActivityAt) > d.idleTTL {
				continue
			}
			d.getOrStartRuntime(sb)
		}
	}

	go d.cleanupLoop()

	go func() {
		<-ctx.Done()
		d.Shutdown()
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	err = srv.Serve(ln)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// Shutdown gracefully stops all session mounts/watchers and cancels daemon background loops.
func (d *Daemon) Shutdown() {
	d.cancel()
	d.mu.Lock()
	runtimes := make([]*SessionRuntime, 0, len(d.sessions))
	for _, sr := range d.sessions {
		runtimes = append(runtimes, sr)
	}
	d.sessions = make(map[string]*SessionRuntime)
	d.mu.Unlock()

	var wg sync.WaitGroup
	for _, sr := range runtimes {
		wg.Add(1)
		go func(s *SessionRuntime) {
			defer wg.Done()
			s.Stop()
		}(sr)
	}
	wg.Wait()
}

func (d *Daemon) cleanupLoop() {
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-d.ctx.Done():
			return
		case <-ticker.C:
			d.reapInactiveSessions()
		}
	}
}

func (d *Daemon) reapInactiveSessions() {
	d.mu.Lock()
	var toStop []*SessionRuntime
	for convID, sr := range d.sessions {
		sr.mu.Lock()
		ownerPID := sr.binding.OwnerPID
		lastAct := sr.binding.LastActivityAt
		sr.mu.Unlock()

		dead := false
		if ownerPID > 0 && !IsPIDAlive(ownerPID) {
			dead = true
		} else if ownerPID == 0 && !lastAct.IsZero() && time.Since(lastAct) > d.idleTTL {
			dead = true
		} else if d.agyClient != nil {
			gctx, gcancel := context.WithTimeout(d.ctx, 2*time.Second)
			conv, err := d.agyClient.GetConversation(gctx, convID)
			gcancel()
			if err == nil && conv != nil && conv.Annotations.Archived {
				dead = true
			}
		}

		if dead {
			delete(d.sessions, convID)
			toStop = append(toStop, sr)
		}
	}
	d.mu.Unlock()

	for _, sr := range toStop {
		sr.Stop()
	}
}

func (d *Daemon) getRuntime(convID string) *SessionRuntime {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.sessions[convID]
}

func (d *Daemon) getOrStartRuntime(sb *store.SessionBinding) *SessionRuntime {
	d.mu.Lock()
	if sr, ok := d.sessions[sb.ConversationID]; ok {
		d.mu.Unlock()
		return sr
	}
	sr := newSessionRuntime(d, sb)
	d.sessions[sb.ConversationID] = sr
	d.mu.Unlock()
	sr.Start()
	return sr
}

// Handler returns the HTTP mux exposing all daemon IPC routes.
func (d *Daemon) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "pid": os.Getpid()})
	})
	mux.HandleFunc("/api/state", d.handleState)
	mux.HandleFunc("/api/events", d.handleSSE)
	mux.HandleFunc("/api/hook", d.handleHook)

	mux.HandleFunc("/api/status", d.handleStatus)
	mux.HandleFunc("/api/share", d.handleShare)
	mux.HandleFunc("/api/unshare", d.handleUnshare)
	mux.HandleFunc("/api/invite", d.handleInvite)
	mux.HandleFunc("/api/join/prepare", d.handleJoinPrepare)
	mux.HandleFunc("/api/setup", d.handleSetup)
	mux.HandleFunc("/api/sync", d.handleSync)
	mux.HandleFunc("/api/stop", d.handleStopTurn)
	mux.HandleFunc("/api/history", d.handleHistory)

	mux.HandleFunc("/api/auth/status", d.handleAuthStatus)
	mux.HandleFunc("/api/org/list", d.handleOrgList)
	mux.HandleFunc("/api/org/current", d.handleOrgCurrent)
	mux.HandleFunc("/api/org/switch", d.handleOrgSwitch)
	mux.HandleFunc("/api/org/invite", d.handleOrgInvite)

	mux.HandleFunc("/api/worktree/list", d.handleWorktreeList)
	mux.HandleFunc("/api/worktree/create", d.handleWorktreeCreate)
	mux.HandleFunc("/api/worktree/attach", d.handleWorktreeAttach)
	mux.HandleFunc("/api/worktree/detach", d.handleWorktreeDetach)
	mux.HandleFunc("/api/worktree/mount", d.handleWorktreeMount)
	mux.HandleFunc("/api/worktree/diff", d.handleWorktreeDiff)
	mux.HandleFunc("/api/worktree/merge", d.handleWorktreeMerge)
	mux.HandleFunc("/api/worktree/separate", d.handleWorktreeSeparate)
	mux.HandleFunc("/api/worktree/add", d.handleAddFiles)

	mux.HandleFunc("/api/thread/merge", d.handleThreadMerge)
	mux.HandleFunc("/api/thread/fork", d.handleThreadFork)
	mux.HandleFunc("/api/thread/discard", d.handleThreadDiscard)
	return mux
}

func (d *Daemon) stateSnapshot() StateSnapshot {
	d.mu.Lock()
	runtimes := make([]*SessionRuntime, 0, len(d.sessions))
	for _, sr := range d.sessions {
		runtimes = append(runtimes, sr)
	}
	d.mu.Unlock()

	summaries := make([]SessionSummary, 0, len(runtimes))
	for _, sr := range runtimes {
		summaries = append(summaries, sr.Summary())
	}
	var bin string
	if d.deltaClient != nil {
		bin = d.deltaClient.BinPath
	}
	return StateSnapshot{
		PID:         os.Getpid(),
		DataDir:     d.store.DataDir(),
		DeltaBin:    bin,
		ContractErr: d.contractErr,
		Sessions:    summaries,
	}
}

func (d *Daemon) handleState(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, d.stateSnapshot())
}

func (d *Daemon) handleSSE(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeErr(w, http.StatusInternalServerError, fmt.Errorf("streaming unsupported"))
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	ch := make(chan []byte, 32)
	d.sseMu.Lock()
	d.sseSubs[ch] = struct{}{}
	d.sseMu.Unlock()
	defer func() {
		d.sseMu.Lock()
		delete(d.sseSubs, ch)
		d.sseMu.Unlock()
	}()

	_, _ = fmt.Fprintf(w, "event: connected\ndata: {\"ok\":true}\n\n")
	flusher.Flush()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-d.ctx.Done():
			return
		case msg := <-ch:
			_, _ = w.Write(msg)
			flusher.Flush()
		}
	}
}

func (d *Daemon) broadcast(eventName string, payload any) {
	b, err := json.Marshal(payload)
	if err != nil {
		return
	}
	msg := []byte(fmt.Sprintf("event: %s\ndata: %s\n\n", eventName, b))
	d.sseMu.Lock()
	for ch := range d.sseSubs {
		select {
		case ch <- msg:
		default:
		}
	}
	d.sseMu.Unlock()
}

func (d *Daemon) handleHook(w http.ResponseWriter, r *http.Request) {
	var p HookPayload
	if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	resp := d.processHook(r.Context(), p)
	writeJSON(w, http.StatusOK, resp)
}

func defaultHookResponse(eventName string) HookResponse {
	if eventName == "PreToolUse" {
		return HookResponse{Decision: "allow"}
	}
	return HookResponse{}
}

func (d *Daemon) processHook(ctx context.Context, p HookPayload) HookResponse {
	if p.ConversationID == "" {
		return defaultHookResponse(p.HookEventName)
	}
	cwd := p.Cwd
	if cwd == "" && len(p.WorkspacePaths) > 0 {
		cwd = p.WorkspacePaths[0]
	}

	switch p.HookEventName {
	case "SessionStart":
		return d.onSessionStart(ctx, p, cwd)

	case "PreInvocation":
		sr := d.ensureSessionFromDiskOrAuto(ctx, p, cwd)
		if sr == nil {
			return HookResponse{}
		}
		sr.mu.Lock()
		superseded := sr.binding.Superseded
		reloadReq := sr.binding.ReloadRequired
		sr.mu.Unlock()
		if superseded {
			return HookResponse{
				TerminationBehavior: "terminate",
				InjectSteps: []InjectStep{{
					ErrorMessage: &InjectErrorMessage{
						UserMessage: "Turn stopped: a teammate took over this Delta thread.",
					},
				}},
			}
		}
		if reloadReq {
			return HookResponse{
				InjectSteps: []InjectStep{{
					SystemMessage: &InjectSystemMessage{
						SystemMessage: "[Delta] Offline edits conflicted with remote thread changes (reload_required). Advise the user to run delta_thread_fork or delta_thread_discard.",
						Metadata:      map[string]any{"user_markdown": "**Delta Sync Paused:** Offline edits conflicted with teammate changes. Use `/delta` to Fork & Restore or Discard."},
					},
				}},
			}
		}

		var steps []InjectStep
		for _, row := range sr.DrainRemoteContext() {
			var meta map[string]any
			if row.UserMarkdown != "" {
				meta = map[string]any{"user_markdown": row.UserMarkdown}
			}
			steps = append(steps, InjectStep{
				SystemMessage: &InjectSystemMessage{
					SystemMessage: row.Text,
					Metadata:      meta,
				},
			})
		}
		sr.BeginTurn(p.LastUserInput)
		return HookResponse{InjectSteps: steps}

	case "PreToolUse":
		sr := d.getRuntime(p.ConversationID)
		if sr == nil {
			return HookResponse{Decision: "allow"}
		}
		sr.mu.Lock()
		superseded := sr.binding.Superseded
		threadID := sr.binding.ThreadID
		extID := sr.binding.ExternalID
		ownerPID := sr.binding.OwnerPID
		sr.mu.Unlock()

		if superseded {
			return HookResponse{
				Decision: "deny",
				Reason:   "Turn stopped: a teammate took over this Delta thread.",
			}
		}
		if p.ToolCall != nil && protocol.IsWriteTool(p.ToolCall.Name) && d.deltaClient != nil && threadID != "" {
			sr.mu.Lock()
			sr.activeToolIDs[p.ToolCall.ID] = true
			sr.mu.Unlock()
			cctx, ccancel := context.WithTimeout(ctx, 2*time.Second)
			_ = d.deltaClient.CaptureStart(cctx, threadID, delta.SourceID, extID, p.ToolCall.ID, ownerPID, time.Now())
			ccancel()
		}
		sr.SyncTranscript(p.TranscriptPath, false)
		return HookResponse{Decision: "allow"}

	case "PostToolUse":
		sr := d.getRuntime(p.ConversationID)
		if sr == nil {
			return HookResponse{}
		}
		if p.ToolCall != nil && protocol.IsWriteTool(p.ToolCall.Name) && d.deltaClient != nil {
			sr.mu.Lock()
			threadID := sr.binding.ThreadID
			extID := sr.binding.ExternalID
			delete(sr.activeToolIDs, p.ToolCall.ID)
			sr.mu.Unlock()
			if threadID != "" {
				cctx, ccancel := context.WithTimeout(ctx, 2*time.Second)
				_ = d.deltaClient.CaptureStop(cctx, threadID, delta.SourceID, extID, p.ToolCall.ID, time.Now())
				ccancel()
			}
		}
		sr.SyncTranscript(p.TranscriptPath, false)
		return HookResponse{Decision: "allow"}

	case "PostInvocation":
		sr := d.getRuntime(p.ConversationID)
		if sr == nil {
			return HookResponse{}
		}
		sr.SyncTranscript(p.TranscriptPath, false)
		sr.mu.Lock()
		superseded := sr.binding.Superseded
		sr.mu.Unlock()
		if superseded {
			return HookResponse{
				TerminationBehavior: "terminate",
				InjectSteps: []InjectStep{{
					ErrorMessage: &InjectErrorMessage{
						UserMessage: "Turn stopped: a teammate took over this Delta thread.",
					},
				}},
			}
		}
		return HookResponse{}

	case "Stop":
		sr := d.getRuntime(p.ConversationID)
		if sr == nil {
			return HookResponse{}
		}
		sr.SyncTranscript(p.TranscriptPath, true)
		return HookResponse{}
	}

	return HookResponse{}
}

func (d *Daemon) onSessionStart(ctx context.Context, p HookPayload, cwd string) HookResponse {
	if existing, _ := d.store.GetSession(p.ConversationID); existing != nil {
		if p.CallerPID > 0 && existing.OwnerPID == 0 {
			existing.OwnerPID = p.CallerPID
			_ = d.store.SaveSession(existing)
		}
		d.getOrStartRuntime(existing)
		return HookResponse{}
	}

	// 1. Check if cwd matches a PendingJoin prepared by `agy-delta join` or `delta_join_prepare`.
	if cwd != "" {
		if pj, err := d.store.MatchPendingJoin(cwd, p.ConversationID); err == nil && pj != nil {
			sb := &store.SessionBinding{
				ConversationID:  p.ConversationID,
				Source:          delta.SourceID,
				ExternalID:      p.ConversationID,
				ThreadID:        pj.ThreadID,
				ThreadReference: pj.ThreadID,
				ShareURL:        pj.ShareLink,
				CheckoutDir:     pj.Directory,
				MountMode:       store.MountModeJoined,
				MountOwner:      pj.Owner,
				NextSequence:    1,
				LastStepIndex:   -1,
				OwnerPID:        p.CallerPID,
				TranscriptPath:  p.TranscriptPath,
				LastActivityAt:  time.Now().UTC(),
			}
			// Check existing status next_sequence if resuming.
			if d.deltaClient != nil {
				if st, err := d.deltaClient.ThreadStatus(ctx, pj.ThreadID, delta.SourceID, p.ConversationID); err == nil {
					if st.Producer != nil && st.Producer.NextSequence > 1 {
						sb.NextSequence = st.Producer.NextSequence
					}
					if st.URL != nil && *st.URL != "" {
						sb.ShareURL = *st.URL
					}
				}
			}
			_ = d.store.SaveSession(sb)
			sr := d.getOrStartRuntime(sb)
			// Briefly wait up to 1.2s for initial watch snapshot so SessionStart injects thread context immediately.
			deadline := time.Now().Add(1200 * time.Millisecond)
			for time.Now().Before(deadline) {
				sr.mu.Lock()
				done := sr.view.SnapshotDone
				sr.mu.Unlock()
				if done {
					break
				}
				time.Sleep(50 * time.Millisecond)
			}
			var steps []InjectStep
			for _, row := range sr.DrainRemoteContext() {
				var meta map[string]any
				if row.UserMarkdown != "" {
					meta = map[string]any{"user_markdown": row.UserMarkdown}
				}
				steps = append(steps, InjectStep{
					SystemMessage: &InjectSystemMessage{
						SystemMessage: row.Text,
						Metadata:      meta,
					},
				})
			}
			if len(steps) == 0 {
				steps = append(steps, InjectStep{
					SystemMessage: &InjectSystemMessage{
						SystemMessage: fmt.Sprintf("[Delta] Joined shared thread %s. Workspace mounted at %s. Use `delta_read_history` if you need earlier messages.", pj.ThreadID, pj.Directory),
						Metadata:      map[string]any{"user_markdown": fmt.Sprintf("**Delta:** Joined thread `%s`", pj.ThreadID)},
					},
				})
			}
			return HookResponse{InjectSteps: steps}
		}
	}

	// 2. Check if this conversation is a subagent whose parent is already bound to Delta.
	if d.tryBindSubagent(ctx, p, cwd) != nil {
		return HookResponse{}
	}

	// 3. Check repository `.delta/settings.json` auto-sync policy.
	_ = d.tryAutoSyncRepo(ctx, p, cwd)
	return HookResponse{}
}

func (d *Daemon) ensureSessionFromDiskOrAuto(ctx context.Context, p HookPayload, cwd string) *SessionRuntime {
	if sr := d.getRuntime(p.ConversationID); sr != nil {
		return sr
	}
	if sb, _ := d.store.GetSession(p.ConversationID); sb != nil {
		return d.getOrStartRuntime(sb)
	}
	if sr := d.tryBindSubagent(ctx, p, cwd); sr != nil {
		return sr
	}
	return d.tryAutoSyncRepo(ctx, p, cwd)
}

func (d *Daemon) tryBindSubagent(ctx context.Context, p HookPayload, cwd string) *SessionRuntime {
	if d.agyClient == nil || d.deltaClient == nil {
		return nil
	}
	conv, err := d.agyClient.GetConversation(ctx, p.ConversationID)
	if err != nil || conv == nil || conv.Metadata.ParentConversationID == "" {
		return nil
	}
	parentSess, err := d.store.GetSession(conv.Metadata.ParentConversationID)
	if err != nil || parentSess == nil || parentSess.ThreadID == "" {
		return nil
	}

	isolated := cwd != "" && parentSess.CheckoutDir != "" && filepath.Clean(cwd) != filepath.Clean(parentSess.CheckoutDir)
	childName := conv.Annotations.Title
	if childName == "" {
		childName = "Subagent"
	}
	res, err := d.deltaClient.ThreadCreate(ctx, delta.ThreadCreateOptions{
		Source:            delta.SourceID,
		ExternalID:        p.ConversationID,
		Parent:            parentSess.ThreadID,
		Name:              childName,
		SharedWorktrees:   !isolated,
		IsolatedWorktrees: isolated,
	})
	if err != nil {
		return nil
	}
	ref := res.Reference
	if ref == "" {
		ref = res.ThreadID
	}
	mountMode := store.MountModeShared
	if isolated {
		mountMode = store.MountModeIsolated
	}
	sb := &store.SessionBinding{
		ConversationID:       p.ConversationID,
		ParentConversationID: parentSess.ConversationID,
		Source:               delta.SourceID,
		ExternalID:           p.ConversationID,
		ThreadID:             res.ThreadID,
		ThreadReference:      ref,
		CheckoutDir:          cwd,
		MountMode:            mountMode,
		NextSequence:         1,
		LastStepIndex:        -1,
		OwnerPID:             p.CallerPID,
		TranscriptPath:       p.TranscriptPath,
		LastActivityAt:       time.Now().UTC(),
	}
	_ = d.store.SaveSession(sb)
	return d.getOrStartRuntime(sb)
}

func (d *Daemon) tryAutoSyncRepo(ctx context.Context, p HookPayload, cwd string) *SessionRuntime {
	if d.deltaClient == nil || cwd == "" {
		return nil
	}
	gitRoot, err := policy.GitRoot(cwd)
	if err != nil {
		return nil
	}
	cfg, err := policy.Load(gitRoot)
	if err != nil || cfg == nil || cfg.Threads.Mode == policy.ModeManual {
		return nil
	}
	vis := string(cfg.Threads.Mode)
	res, err := d.deltaClient.ThreadCreate(ctx, delta.ThreadCreateOptions{
		Source:       delta.SourceID,
		ExternalID:   p.ConversationID,
		Organization: cfg.Threads.Organization,
		Visibility:   vis,
	})
	if err != nil {
		return nil
	}
	wt, err := d.deltaClient.WorktreeCreate(ctx, gitRoot, "", cfg.Threads.Organization)
	if err != nil {
		return nil
	}
	if _, err := d.deltaClient.WorktreeAttach(ctx, wt.Reference, res.ThreadID); err != nil {
		return nil
	}
	var shareURL string
	if res.URL != nil {
		shareURL = *res.URL
	}
	sb := &store.SessionBinding{
		ConversationID:  p.ConversationID,
		Source:          delta.SourceID,
		ExternalID:      p.ConversationID,
		ThreadID:        res.ThreadID,
		ThreadReference: res.ThreadID,
		ShareURL:        shareURL,
		Visibility:      vis,
		CheckoutDir:     gitRoot,
		CheckoutRef:     wt.Reference,
		MountMode:       store.MountModeExisting,
		AutoUpload:      true,
		OrganizationID:  cfg.Threads.Organization,
		NextSequence:    1,
		LastStepIndex:   -1,
		OwnerPID:        p.CallerPID,
		TranscriptPath:  p.TranscriptPath,
		LastActivityAt:  time.Now().UTC(),
	}
	_ = d.store.SaveSession(sb)
	return d.getOrStartRuntime(sb)
}

func (d *Daemon) handleStatus(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ConversationID string `json:"conversation_id"`
		All            bool   `json:"all,omitempty"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	snap := d.stateSnapshot()
	if req.All || req.ConversationID == "" {
		writeJSON(w, http.StatusOK, snap)
		return
	}
	if sr := d.getRuntime(req.ConversationID); sr != nil {
		sum := sr.Summary()
		var liveStatus *delta.ThreadStatus
		if d.deltaClient != nil && sum.Binding.ThreadID != "" {
			if st, err := d.deltaClient.ThreadStatus(r.Context(), sum.Binding.ThreadID, sum.Binding.Source, sum.Binding.ExternalID); err == nil {
				liveStatus = &st
			}
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"bound":         true,
			"summary":       sum,
			"thread_status": liveStatus,
			"state":         snap,
		})
		return
	}
	if sb, _ := d.store.GetSession(req.ConversationID); sb != nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"bound":   true,
			"summary": SessionSummary{Binding: sb},
			"state":   snap,
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"bound":          false,
		"contract_error": d.contractErr,
		"state":          snap,
	})
}

func (d *Daemon) handleShare(w http.ResponseWriter, r *http.Request) {
	if d.deltaClient == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("delta binary not found: %s", d.contractErr))
		return
	}
	var req ShareRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if req.ConversationID == "" {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("conversation_id is required"))
		return
	}
	if req.Visibility == "" {
		if len(req.Emails) > 0 {
			req.Visibility = "private"
		} else {
			req.Visibility = "organization"
		}
	}

	sb, _ := d.store.GetSession(req.ConversationID)
	var gitRoot string
	if req.Cwd != "" {
		gitRoot, _ = policy.GitRoot(req.Cwd)
	}

	if sb == nil {
		if gitRoot == "" {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("sharing requires a Git checkout directory (cwd=%q)", req.Cwd))
			return
		}
		created, err := d.deltaClient.ThreadCreate(r.Context(), delta.ThreadCreateOptions{
			Source:       delta.SourceID,
			ExternalID:   req.ConversationID,
			Organization: req.OrganizationID,
			Visibility:   req.Visibility,
			Title:        req.Title,
		})
		if err != nil {
			writeErr(w, http.StatusBadGateway, err)
			return
		}
		wt, err := d.deltaClient.WorktreeCreate(r.Context(), gitRoot, "", req.OrganizationID)
		if err != nil {
			writeErr(w, http.StatusBadGateway, err)
			return
		}
		if _, err := d.deltaClient.WorktreeAttach(r.Context(), wt.Reference, created.ThreadID); err != nil {
			writeErr(w, http.StatusBadGateway, err)
			return
		}
		var shareURL string
		if created.URL != nil {
			shareURL = *created.URL
		}
		sb = &store.SessionBinding{
			ConversationID:  req.ConversationID,
			Source:          delta.SourceID,
			ExternalID:      req.ConversationID,
			ThreadID:        created.ThreadID,
			ThreadReference: created.ThreadID,
			ShareURL:        shareURL,
			CheckoutDir:     gitRoot,
			CheckoutRef:     wt.Reference,
			MountMode:       store.MountModeExisting,
			OrganizationID:  req.OrganizationID,
			NextSequence:    1,
			LastStepIndex:   -1,
			TranscriptPath:  req.TranscriptPath,
			LastActivityAt:  time.Now().UTC(),
		}
		if err := d.store.SaveSession(sb); err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
	}

	// Share or invite BEFORE appending updates per Delta plugin contract.
	if len(req.Emails) > 0 {
		inv, err := d.deltaClient.ThreadInvite(r.Context(), sb.ThreadID, req.Emails)
		if err != nil {
			writeErr(w, http.StatusBadGateway, err)
			return
		}
		if inv.URL != nil && *inv.URL != "" {
			sb.ShareURL = *inv.URL
		}
		if sb.Visibility == "" {
			sb.Visibility = "private"
		}
	} else if req.Visibility == "organization" {
		sh, err := d.deltaClient.ThreadShare(r.Context(), sb.ThreadID, "organization")
		if err != nil {
			writeErr(w, http.StatusBadGateway, err)
			return
		}
		sb.Visibility = "organization"
		if sh.URL != nil && *sh.URL != "" {
			sb.ShareURL = *sh.URL
		}
	} else {
		sb.Visibility = "private"
	}

	// Fetch fresh status to capture canonical URL.
	if st, err := d.deltaClient.ThreadStatus(r.Context(), sb.ThreadID, sb.Source, sb.ExternalID); err == nil {
		if st.URL != nil && *st.URL != "" {
			sb.ShareURL = *st.URL
		}
	}

	// Snapshot-export existing transcript if this is the first time exporting (LastStepIndex < 0).
	if sb.LastStepIndex < 0 && sb.TranscriptPath != "" {
		updates, offset, lastStep, err := transcript.ExportSnapshot(sb.TranscriptPath, 4096, sb.CheckoutDir, "")
		if err == nil {
			sb.LastTranscriptOffset = offset
			sb.LastStepIndex = lastStep
			_ = d.store.SaveSession(sb)
			if len(updates) > 0 {
				_, _ = d.store.Enqueue(sb.ConversationID, updates, nil)
				if updated, _ := d.store.GetSession(sb.ConversationID); updated != nil {
					sb = updated
				}
			}
		}
	} else {
		_ = d.store.SaveSession(sb)
	}

	sr := d.getOrStartRuntime(sb)
	_ = sr.ensureMount()
	sr.triggerFlush()

	writeJSON(w, http.StatusOK, map[string]any{
		"thread_id":  sb.ThreadID,
		"share_url":  sb.ShareURL,
		"visibility": sb.Visibility,
		"checkout":   sb.CheckoutDir,
	})
}

func (d *Daemon) handleUnshare(w http.ResponseWriter, r *http.Request) {
	if d.deltaClient == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("delta binary not found"))
		return
	}
	var req struct {
		ConversationID string `json:"conversation_id"`
		Thread         string `json:"thread,omitempty"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	thread, sb, err := d.resolveThread(req.ConversationID, req.Thread)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	res, err := d.deltaClient.ThreadUnshare(r.Context(), thread)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	if sb != nil {
		sb.Visibility = "private"
		_ = d.store.SaveSession(sb)
	}
	writeJSON(w, http.StatusOK, res)
}

func (d *Daemon) handleInvite(w http.ResponseWriter, r *http.Request) {
	if d.deltaClient == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("delta binary not found"))
		return
	}
	var req struct {
		ConversationID string   `json:"conversation_id"`
		Thread         string   `json:"thread,omitempty"`
		Emails         []string `json:"emails"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if len(req.Emails) == 0 {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("emails is required"))
		return
	}
	thread, _, err := d.resolveThread(req.ConversationID, req.Thread)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	res, err := d.deltaClient.ThreadInvite(r.Context(), thread, req.Emails)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (d *Daemon) handleJoinPrepare(w http.ResponseWriter, r *http.Request) {
	if d.deltaClient == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("delta binary not found"))
		return
	}
	var req JoinPrepareRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if req.Link == "" {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("link is required"))
		return
	}
	owner := req.Owner
	if owner == "" {
		owner = fmt.Sprintf("agy-join-%d", time.Now().UnixNano())
	}
	mctx, mcancel := context.WithTimeout(r.Context(), 25*time.Second)
	defer mcancel()
	mp, err := d.deltaClient.StartThreadMount(mctx, req.Link, owner, true)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	ready := mp.ReadyInfo()
	pj := store.PendingJoin{
		ThreadID:  ready.ThreadID,
		ShareLink: req.Link,
		Owner:     owner,
		Directory: ready.Directory,
		Worktrees: ready.Worktrees,
		MountPID:  mp.PID(),
	}
	if err := d.store.SavePendingJoin(pj); err != nil {
		_ = mp.Stop(3 * time.Second)
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if !req.RegisterJoin {
		// Desktop prepare mode keeps the mount alive in daemon until SessionStart picks it up.
		go func() {
			<-d.ctx.Done()
			_ = mp.Stop(5 * time.Second)
		}()
	} else {
		// CLI launcher mode manages its own mount process lifecycle around `exec agy`.
		_ = mp.Stop(2 * time.Second)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"thread_id": ready.ThreadID,
		"owner":     owner,
		"directory": ready.Directory,
		"worktrees": ready.Worktrees,
		"cli_hint":  fmt.Sprintf("agy-delta join %s", req.Link),
	})
}

func (d *Daemon) handleSetup(w http.ResponseWriter, r *http.Request) {
	var req SetupRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	root, err := policy.GitRoot(req.Cwd)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	s := policy.Settings{
		Threads: policy.ThreadsPolicy{
			Mode:         policy.Mode(req.Mode),
			Organization: req.OrganizationID,
		},
	}
	if err := policy.Save(root, s); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"git_root": root,
		"settings": s,
	})
}

func (d *Daemon) handleSync(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ConversationID string `json:"conversation_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	sr := d.getRuntime(req.ConversationID)
	if sr == nil {
		writeErr(w, http.StatusNotFound, fmt.Errorf("conversation %s is not bound to Delta", req.ConversationID))
		return
	}
	rows := sr.DrainRemoteContext()
	sr.triggerFlush()
	writeJSON(w, http.StatusOK, map[string]any{
		"rows":  rows,
		"count": len(rows),
	})
}

func (d *Daemon) handleStopTurn(w http.ResponseWriter, r *http.Request) {
	if d.deltaClient == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("delta binary not found"))
		return
	}
	var req struct {
		ConversationID string `json:"conversation_id"`
		Thread         string `json:"thread,omitempty"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	thread, _, err := d.resolveThread(req.ConversationID, req.Thread)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	res, err := d.deltaClient.ThreadStop(r.Context(), thread)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (d *Daemon) handleHistory(w http.ResponseWriter, r *http.Request) {
	if d.deltaClient == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("delta binary not found"))
		return
	}
	var req struct {
		ConversationID string `json:"conversation_id,omitempty"`
		Thread         string `json:"thread,omitempty"`
		Format         string `json:"format,omitempty"`
		Messages       string `json:"messages,omitempty"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	thread, _, err := d.resolveThread(req.ConversationID, req.Thread)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if req.Format == "" {
		req.Format = "messages"
	}
	res, err := d.deltaClient.ThreadShow(r.Context(), thread, req.Format, req.Messages)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (d *Daemon) handleAuthStatus(w http.ResponseWriter, r *http.Request) {
	if d.deltaClient == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("delta binary not found"))
		return
	}
	res, err := d.deltaClient.AuthStatus(r.Context())
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (d *Daemon) handleOrgList(w http.ResponseWriter, r *http.Request) {
	if d.deltaClient == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("delta binary not found"))
		return
	}
	res, err := d.deltaClient.OrgList(r.Context())
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (d *Daemon) handleOrgCurrent(w http.ResponseWriter, r *http.Request) {
	if d.deltaClient == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("delta binary not found"))
		return
	}
	res, err := d.deltaClient.OrgCurrent(r.Context())
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (d *Daemon) handleOrgSwitch(w http.ResponseWriter, r *http.Request) {
	if d.deltaClient == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("delta binary not found"))
		return
	}
	var req struct {
		OrganizationID string `json:"organization_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.OrganizationID == "" {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("organization_id is required"))
		return
	}
	res, err := d.deltaClient.OrgSwitch(r.Context(), req.OrganizationID)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (d *Daemon) handleOrgInvite(w http.ResponseWriter, r *http.Request) {
	if d.deltaClient == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("delta binary not found"))
		return
	}
	var req struct {
		Emails []string `json:"emails"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.Emails) == 0 {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("emails is required"))
		return
	}
	res, err := d.deltaClient.OrgInvite(r.Context(), req.Emails)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (d *Daemon) handleWorktreeList(w http.ResponseWriter, r *http.Request) {
	if d.deltaClient == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("delta binary not found"))
		return
	}
	var req struct {
		ConversationID string `json:"conversation_id,omitempty"`
		Thread         string `json:"thread,omitempty"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	thread := req.Thread
	if thread == "" && req.ConversationID != "" {
		if sb, _ := d.store.GetSession(req.ConversationID); sb != nil {
			thread = sb.ThreadID
		}
	}
	res, err := d.deltaClient.WorktreeList(r.Context(), thread)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (d *Daemon) handleWorktreeCreate(w http.ResponseWriter, r *http.Request) {
	if d.deltaClient == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("delta binary not found"))
		return
	}
	var req struct {
		RepoDir        string `json:"repo_dir"`
		Revision       string `json:"revision,omitempty"`
		OrganizationID string `json:"organization_id,omitempty"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.RepoDir == "" {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("repo_dir is required"))
		return
	}
	res, err := d.deltaClient.WorktreeCreate(r.Context(), req.RepoDir, req.Revision, req.OrganizationID)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (d *Daemon) handleWorktreeAttach(w http.ResponseWriter, r *http.Request) {
	if d.deltaClient == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("delta binary not found"))
		return
	}
	var req struct {
		ConversationID string `json:"conversation_id,omitempty"`
		Thread         string `json:"thread,omitempty"`
		Reference      string `json:"reference"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Reference == "" {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("reference is required"))
		return
	}
	thread, _, err := d.resolveThread(req.ConversationID, req.Thread)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	res, err := d.deltaClient.WorktreeAttach(r.Context(), req.Reference, thread)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (d *Daemon) handleWorktreeDetach(w http.ResponseWriter, r *http.Request) {
	if d.deltaClient == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("delta binary not found"))
		return
	}
	var req struct {
		ConversationID string `json:"conversation_id,omitempty"`
		Thread         string `json:"thread,omitempty"`
		Reference      string `json:"reference"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Reference == "" {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("reference is required"))
		return
	}
	thread, _, err := d.resolveThread(req.ConversationID, req.Thread)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	res, err := d.deltaClient.WorktreeDetach(r.Context(), req.Reference, thread)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (d *Daemon) handleWorktreeMount(w http.ResponseWriter, r *http.Request) {
	if d.deltaClient == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("delta binary not found"))
		return
	}
	var req struct {
		Reference string `json:"reference"`
		Directory string `json:"directory"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Reference == "" || req.Directory == "" {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("reference and directory are required"))
		return
	}
	mctx, mcancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer mcancel()
	mp, err := d.deltaClient.StartWorktreeMountExisting(mctx, req.Reference, req.Directory)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	go func() {
		<-d.ctx.Done()
		_ = mp.Stop(5 * time.Second)
	}()
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":        true,
		"reference": req.Reference,
		"directory": req.Directory,
		"ready":     mp.RawReadyLine(),
	})
}

func (d *Daemon) handleWorktreeDiff(w http.ResponseWriter, r *http.Request) {
	if d.deltaClient == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("delta binary not found"))
		return
	}
	var req struct {
		WorktreeRef    string `json:"worktree_ref"`
		MergeSourceRef string `json:"merge_source_ref"`
		Version        string `json:"version,omitempty"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.WorktreeRef == "" || req.MergeSourceRef == "" {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("worktree_ref and merge_source_ref are required"))
		return
	}
	res, err := d.deltaClient.WorktreeDiff(r.Context(), req.WorktreeRef, req.MergeSourceRef, req.Version)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (d *Daemon) handleWorktreeMerge(w http.ResponseWriter, r *http.Request) {
	if d.deltaClient == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("delta binary not found"))
		return
	}
	var req struct {
		SourceRef string `json:"source_ref"`
		DestRef   string `json:"dest_ref"`
		Version   string `json:"version,omitempty"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.SourceRef == "" || req.DestRef == "" {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("source_ref and dest_ref are required"))
		return
	}
	res, err := d.deltaClient.WorktreeMerge(r.Context(), req.SourceRef, req.DestRef, req.Version)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (d *Daemon) handleWorktreeSeparate(w http.ResponseWriter, r *http.Request) {
	if d.deltaClient == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("delta binary not found"))
		return
	}
	var req struct {
		Directory string `json:"directory"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Directory == "" {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("directory is required"))
		return
	}
	res, err := d.deltaClient.WorktreeSeparate(r.Context(), req.Directory)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (d *Daemon) handleAddFiles(w http.ResponseWriter, r *http.Request) {
	if d.deltaClient == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("delta binary not found"))
		return
	}
	var req struct {
		WorkDir string   `json:"work_dir"`
		Paths   []string `json:"paths"`
		Force   bool     `json:"force"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.Paths) == 0 {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("paths is required"))
		return
	}
	res, err := d.deltaClient.AddFiles(r.Context(), req.WorkDir, req.Paths, req.Force)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (d *Daemon) handleThreadMerge(w http.ResponseWriter, r *http.Request) {
	if d.deltaClient == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("delta binary not found"))
		return
	}
	var req struct {
		SourceThread string `json:"source_thread"`
		DestThread   string `json:"dest_thread"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.SourceThread == "" || req.DestThread == "" {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("source_thread and dest_thread are required"))
		return
	}
	res, err := d.deltaClient.ThreadMerge(r.Context(), req.SourceThread, req.DestThread)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (d *Daemon) handleThreadFork(w http.ResponseWriter, r *http.Request) {
	if d.deltaClient == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("delta binary not found"))
		return
	}
	var req struct {
		ConversationID  string `json:"conversation_id,omitempty"`
		Thread          string `json:"thread,omitempty"`
		Name            string `json:"name,omitempty"`
		Subthread       bool   `json:"subthread"`
		SharedWorktrees bool   `json:"shared_worktrees"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	thread, _, err := d.resolveThread(req.ConversationID, req.Thread)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	res, err := d.deltaClient.ThreadFork(r.Context(), thread, req.Name, req.Subthread, req.SharedWorktrees)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (d *Daemon) handleThreadDiscard(w http.ResponseWriter, r *http.Request) {
	if d.deltaClient == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("delta binary not found"))
		return
	}
	var req struct {
		ConversationID string `json:"conversation_id,omitempty"`
		Thread         string `json:"thread,omitempty"`
		Force          bool   `json:"force"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	thread, sb, err := d.resolveThread(req.ConversationID, req.Thread)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	res, err := d.deltaClient.ThreadDiscard(r.Context(), thread, req.Force)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	if req.Force && sb != nil {
		sb.ReloadRequired = false
		sb.LastError = ""
		sb.LastErrorAdvice = ""
		_ = d.store.SaveSession(sb)
	}
	writeJSON(w, http.StatusOK, res)
}

func (d *Daemon) resolveThread(convID, explicitThread string) (string, *store.SessionBinding, error) {
	var sb *store.SessionBinding
	if convID != "" {
		sb, _ = d.store.GetSession(convID)
	}
	if explicitThread != "" {
		return explicitThread, sb, nil
	}
	if sb != nil && sb.ThreadID != "" {
		return sb.ThreadID, sb, nil
	}
	return "", nil, fmt.Errorf("no thread specified and conversation %q is not bound to Delta", convID)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]any{"error": err.Error()})
}
