package daemon

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/finleyge/agy-delta/internal/delta"
	"github.com/finleyge/agy-delta/internal/protocol"
	"github.com/finleyge/agy-delta/internal/remote"
	"github.com/finleyge/agy-delta/internal/store"
	"github.com/finleyge/agy-delta/internal/transcript"
)

// SessionRuntime manages active watch, mount, and outbox flush loops for one bound conversation.
type SessionRuntime struct {
	daemon  *Daemon
	mu      sync.Mutex
	syncMu  sync.Mutex
	flushMu sync.Mutex
	binding *store.SessionBinding
	view    *remote.RemoteView
	tracker *transcript.ToolTracker

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	watchProc *delta.WatchProcess
	mountProc *delta.MountProcess

	flushSignal chan struct{}
	closed      bool

	presence  []delta.ThreadUser
	worktrees []delta.WatchWorktree
	children  map[string]delta.WatchChild

	lastTurnPrompt string
	activeToolIDs  map[string]bool
}

func newSessionRuntime(d *Daemon, sb *store.SessionBinding) *SessionRuntime {
	ctx, cancel := context.WithCancel(d.ctx)
	sr := &SessionRuntime{
		daemon:        d,
		binding:       sb,
		view:          remote.NewRemoteView(sb.ThreadID, sb.Ledger, remote.DefaultSnapshotBudget),
		tracker:       &transcript.ToolTracker{},
		ctx:           ctx,
		cancel:        cancel,
		flushSignal:   make(chan struct{}, 1),
		children:      make(map[string]delta.WatchChild),
		activeToolIDs: make(map[string]bool),
	}
	return sr
}

// Start launches the outbox flusher and watch/mount supervisors for this session.
func (sr *SessionRuntime) Start() {
	sr.wg.Add(2)
	go func() {
		defer sr.wg.Done()
		sr.outboxLoop()
	}()
	go func() {
		defer sr.wg.Done()
		sr.watchLoop()
	}()
	_ = sr.ensureMount()
	sr.triggerFlush()
}

// Stop gracefully stops watch and mount subprocesses (giving mount time to upload final edits).
// External mounts (e.g. managed by delta-mux) are never stopped or unmounted by agy-delta.
func (sr *SessionRuntime) Stop() {
	sr.mu.Lock()
	if sr.closed {
		sr.mu.Unlock()
		return
	}
	sr.closed = true
	wp := sr.watchProc
	mp := sr.mountProc
	externalMount := sr.binding.ExternalMount
	sr.watchProc = nil
	sr.mountProc = nil
	sr.mu.Unlock()

	sr.cancel()
	if wp != nil {
		_ = wp.Stop(2 * time.Second)
	}
	if mp != nil && !externalMount {
		_ = mp.Stop(8 * time.Second)
	}
	sr.wg.Wait()
}

func (sr *SessionRuntime) triggerFlush() {
	select {
	case sr.flushSignal <- struct{}{}:
	default:
	}
}

func (sr *SessionRuntime) ensureMount() error {
	sr.mu.Lock()
	if sr.closed || sr.mountProc != nil || sr.binding.ExternalMount || sr.binding.MountMode == store.MountModeExternal {
		sr.mu.Unlock()
		return nil
	}
	mode := sr.binding.MountMode
	checkoutDir := sr.binding.CheckoutDir
	checkoutRef := sr.binding.CheckoutRef
	threadID := sr.binding.ThreadID
	owner := sr.binding.MountOwner
	sr.mu.Unlock()

	if sr.daemon.deltaClient == nil {
		return fmt.Errorf("delta binary unavailable")
	}

	var mp *delta.MountProcess
	var err error
	mctx, mcancel := context.WithTimeout(sr.ctx, 20*time.Second)
	defer mcancel()

	switch mode {
	case store.MountModeExisting:
		if checkoutRef == "" || checkoutDir == "" {
			return nil
		}
		mp, err = sr.daemon.deltaClient.StartWorktreeMountExisting(mctx, checkoutRef, checkoutDir)
	case store.MountModeJoined, store.MountModeIsolated:
		if owner == "" {
			owner = sr.binding.ExternalID
		}
		target := sr.binding.ThreadReference
		if target == "" {
			target = threadID
		}
		mp, err = sr.daemon.deltaClient.StartThreadMount(mctx, target, owner, false)
	default:
		return nil
	}
	if err != nil {
		sr.recordMountError(err)
		return err
	}

	sr.mu.Lock()
	if sr.closed || sr.mountProc != nil {
		sr.mu.Unlock()
		_ = mp.Stop(3 * time.Second)
		return nil
	}
	sr.mountProc = mp
	sr.mu.Unlock()

	go func(proc *delta.MountProcess) {
		<-proc.Done()
		sr.mu.Lock()
		if sr.mountProc == proc {
			sr.mountProc = nil
		}
		sr.mu.Unlock()
	}(mp)

	return nil
}

func (sr *SessionRuntime) hotRemountJoined() {
	sr.mu.Lock()
	if sr.closed || sr.binding.ExternalMount || sr.binding.MountMode != store.MountModeJoined {
		sr.mu.Unlock()
		return
	}
	oldMount := sr.mountProc
	owner := sr.binding.MountOwner
	if owner == "" {
		owner = sr.binding.ExternalID
	}
	target := sr.binding.ThreadReference
	if target == "" {
		target = sr.binding.ThreadID
	}
	sr.mu.Unlock()

	if sr.daemon.deltaClient == nil {
		return
	}
	mctx, mcancel := context.WithTimeout(sr.ctx, 20*time.Second)
	defer mcancel()
	newMount, err := sr.daemon.deltaClient.StartThreadMount(mctx, target, owner, false)
	if err != nil {
		sr.recordMountError(err)
		return
	}

	sr.mu.Lock()
	if sr.closed {
		sr.mu.Unlock()
		_ = newMount.Stop(2 * time.Second)
		return
	}
	sr.mountProc = newMount
	if dir := newMount.ReadyInfo().Directory; dir != "" {
		sr.binding.CheckoutDir = dir
		_ = sr.daemon.store.SaveSession(sr.binding)
	}
	sr.mu.Unlock()

	if oldMount != nil {
		_ = oldMount.Stop(5 * time.Second)
	}
}

func (sr *SessionRuntime) recordMountError(err error) {
	sr.mu.Lock()
	sr.binding.LastError = err.Error()
	var ce *delta.CommandError
	if errors.As(err, &ce) {
		sr.binding.LastErrorAdvice = delta.PermanentFailureAdvice(ce.Code, sr.binding.AutoUpload, ce.Reason)
	}
	_ = sr.daemon.store.SaveSession(sr.binding)
	sr.mu.Unlock()
}

func (sr *SessionRuntime) watchLoop() {
	backoff := 1 * time.Second
	for {
		if sr.ctx.Err() != nil || sr.daemon.deltaClient == nil {
			return
		}
		sr.mu.Lock()
		target := sr.binding.ThreadReference
		if target == "" {
			target = sr.binding.ThreadID
		}
		source := sr.binding.Source
		extID := sr.binding.ExternalID
		ownerPID := sr.binding.OwnerPID
		sr.mu.Unlock()

		wp, err := sr.daemon.deltaClient.StartWatch(sr.ctx, delta.WatchOptions{
			Thread:      target,
			Source:      source,
			ExternalID:  extID,
			Participate: delta.ProducerName,
			OwnerPID:    ownerPID,
		})
		if err != nil {
			select {
			case <-sr.ctx.Done():
				return
			case <-time.After(backoff):
				if backoff < 30*time.Second {
					backoff *= 2
				}
				continue
			}
		}

		sr.mu.Lock()
		if sr.closed {
			sr.mu.Unlock()
			_ = wp.Stop(2 * time.Second)
			return
		}
		sr.watchProc = wp
		sr.mu.Unlock()

		backoff = 1 * time.Second
		for ev := range wp.Events() {
			sr.handleWatchEvent(ev)
		}

		sr.mu.Lock()
		if sr.watchProc == wp {
			sr.watchProc = nil
		}
		sr.mu.Unlock()

		select {
		case <-sr.ctx.Done():
			return
		case <-time.After(backoff):
			if backoff < 30*time.Second {
				backoff *= 2
			}
		}
	}
}

func (sr *SessionRuntime) handleWatchEvent(ev delta.WatchEvent) {
	sr.mu.Lock()
	if err := sr.view.ApplyEvent(ev); err != nil {
		sr.binding.LastError = err.Error()
	}

	switch ev.Type {
	case "ready":
		if ev.Producer != nil {
			pending, _ := sr.daemon.store.Pending(sr.binding.ConversationID)
			if err := store.ValidateFrontier(sr.binding, pending, ev.Producer); err != nil {
				sr.binding.LastError = err.Error()
				sr.binding.LastErrorAdvice = "Frontier mismatch detected; recording paused to preserve sequence integrity."
			}
		}
	case "presence":
		sr.presence = append([]delta.ThreadUser(nil), ev.Users...)
	case "children":
		sr.children = make(map[string]delta.WatchChild, len(ev.Children))
		for _, ch := range ev.Children {
			sr.children[ch.ThreadID] = ch
		}
	case "child":
		if ev.Child != nil {
			sr.children[ev.Child.ThreadID] = *ev.Child
		}
	case "child.remove":
		delete(sr.children, ev.ThreadID)
	case "worktrees":
		sr.worktrees = append([]delta.WatchWorktree(nil), ev.Worktrees...)
		if !sr.binding.ExternalMount && sr.binding.MountMode == store.MountModeJoined {
			go sr.hotRemountJoined()
		}
	case "producer.turn":
		if ev.Status == "superseded" && sr.binding.ActiveTurnSeq != nil && ev.Sequence == *sr.binding.ActiveTurnSeq {
			sr.binding.Superseded = true
			sr.binding.ActiveTurnSeq = nil
		}
	case "error":
		if ev.Error != nil {
			sr.binding.LastError = ev.Error.Error()
			sr.binding.LastErrorAdvice = delta.PermanentFailureAdvice(ev.Error.Code, sr.binding.AutoUpload, ev.Error.Reason)
		}
	}

	_ = sr.daemon.store.SaveSession(sr.binding)
	sr.mu.Unlock()
}

func (sr *SessionRuntime) outboxLoop() {
	retryDelay := time.Duration(0)
	for {
		if retryDelay > 0 {
			select {
			case <-sr.ctx.Done():
				return
			case <-sr.flushSignal:
			case <-time.After(retryDelay):
			}
			retryDelay = 0
		} else {
			select {
			case <-sr.ctx.Done():
				return
			case <-sr.flushSignal:
			}
		}

		delay := sr.flushOnce()
		if delay > 0 {
			retryDelay = delay
		}
	}
}

func (sr *SessionRuntime) flushOnce() time.Duration {
	fctx, fcancel := context.WithTimeout(sr.ctx, 20*time.Second)
	defer fcancel()
	return sr.flushOnceWithContext(fctx)
}

// FlushNow synchronously flushes queued outbox records before ending a session.
func (sr *SessionRuntime) FlushNow(ctx context.Context) {
	for i := 0; i < 5; i++ {
		if ctx.Err() != nil {
			return
		}
		delay := sr.flushOnceWithContext(ctx)
		if delay > 0 {
			return
		}
		sr.mu.Lock()
		convID := sr.binding.ConversationID
		sr.mu.Unlock()
		pending, err := sr.daemon.store.Pending(convID)
		if err != nil || len(pending) == 0 {
			return
		}
	}
}

func (sr *SessionRuntime) flushOnceWithContext(ctx context.Context) time.Duration {
	if sr.daemon.deltaClient == nil {
		return 0
	}
	sr.flushMu.Lock()
	defer sr.flushMu.Unlock()

	sr.mu.Lock()
	convID := sr.binding.ConversationID
	target := sr.binding.ThreadReference
	if target == "" {
		target = sr.binding.ThreadID
	}
	source := sr.binding.Source
	extID := sr.binding.ExternalID
	ackMode := "server"
	if sr.binding.AutoUpload {
		ackMode = "local"
	}
	reloadReq := sr.binding.ReloadRequired
	sr.mu.Unlock()

	if reloadReq {
		return 0
	}

	pending, err := sr.daemon.store.Pending(convID)
	if err != nil || len(pending) == 0 {
		return 0
	}

	// Send in batches up to 50 records.
	batch := pending
	if len(batch) > 50 {
		batch = batch[:50]
	}
	batchTurnBySeq := make(map[int64]*int64, len(batch))
	for _, rec := range batch {
		batchTurnBySeq[rec.Sequence] = rec.TurnSequence
	}

	receipts, err := sr.daemon.deltaClient.ThreadAppend(ctx, target, source, extID, delta.ProducerName, ackMode, batch)

	var ackSeqs []int64
	fencedTurnSeqs := make(map[int64]bool)
	fencedUnknownTurn := false
	for _, r := range receipts {
		switch r.Disposition {
		case "recorded", "duplicate":
			ackSeqs = append(ackSeqs, r.Sequence)
		case "fenced":
			// Fenced records belong to a superseded turn; remove from outbox and only supersede if
			// they belong to the currently active turn.
			ackSeqs = append(ackSeqs, r.Sequence)
			ts := r.TurnSequence
			if ts == nil {
				ts = batchTurnBySeq[r.Sequence]
			}
			if ts != nil {
				fencedTurnSeqs[*ts] = true
			} else {
				fencedUnknownTurn = true
			}
		}
	}
	if len(ackSeqs) > 0 {
		_ = sr.daemon.store.Acknowledge(convID, ackSeqs)
	}

	sr.mu.Lock()
	if sr.binding.ActiveTurnSeq != nil && (fencedTurnSeqs[*sr.binding.ActiveTurnSeq] || fencedUnknownTurn) {
		sr.binding.Superseded = true
		sr.binding.ActiveTurnSeq = nil
	}
	if err != nil {
		sr.binding.LastError = err.Error()
		var ce *delta.CommandError
		if errors.As(err, &ce) {
			if ce.Code == "reload_required" {
				sr.binding.ReloadRequired = true
			}
			sr.binding.LastErrorAdvice = delta.PermanentFailureAdvice(ce.Code, sr.binding.AutoUpload, ce.Reason)
		}
		_ = sr.daemon.store.SaveSession(sr.binding)
		sr.mu.Unlock()

		if delta.ClassifyFailure(err) == delta.FailureTransient {
			if errors.As(err, &ce) && ce.RetryAfterMs != nil && *ce.RetryAfterMs > 0 {
				return time.Duration(*ce.RetryAfterMs) * time.Millisecond
			}
			return 2 * time.Second
		}
		return 0
	}

	sr.binding.LastError = ""
	sr.binding.LastErrorAdvice = ""
	_ = sr.daemon.store.SaveSession(sr.binding)
	sr.mu.Unlock()

	if len(pending) > len(batch) {
		sr.triggerFlush()
	}
	return 0
}

// DrainRemoteContext drains any completed remote messages/comments not yet injected into Antigravity.
func (sr *SessionRuntime) DrainRemoteContext() []remote.RenderedRow {
	sr.mu.Lock()
	defer sr.mu.Unlock()
	rows := sr.view.DrainPending()
	if len(rows) > 0 {
		sr.binding.Ledger = sr.view.Ledger
		_ = sr.daemon.store.SaveSession(sr.binding)
	}
	return rows
}

// BeginTurn enqueues a live turn's `state_update(running)` and `user_message` when needed.
func (sr *SessionRuntime) BeginTurn(lastUserInput string) {
	sr.mu.Lock()
	defer sr.mu.Unlock()

	sr.binding.LastActivityAt = time.Now().UTC()
	if sr.binding.Superseded {
		return
	}

	// Only start a new Delta turn if we don't already have an active one.
	if sr.binding.ActiveTurnSeq == nil {
		turnSeq := sr.binding.NextSequence
		sr.binding.ActiveTurnSeq = &turnSeq
		updates := []protocol.Update{protocol.NewStateUpdate("running")}
		if lastUserInput != "" && lastUserInput != sr.lastTurnPrompt {
			sr.lastTurnPrompt = lastUserInput
			parentExt := ""
			if sr.binding.ParentConversationID != "" {
				if pSess, _ := sr.daemon.store.GetSession(sr.binding.ParentConversationID); pSess != nil {
					parentExt = pSess.ExternalID
				}
			}
			updates = append(updates, protocol.NewUserMessage(
				fmt.Sprintf("turn-%d-user", turnSeq),
				lastUserInput,
				parentExt,
			))
		}
		_ = sr.daemon.store.SaveSession(sr.binding)
		if recs, err := sr.daemon.store.Enqueue(sr.binding.ConversationID, updates, &turnSeq); err == nil && len(recs) > 0 {
			sr.binding.NextSequence = recs[len(recs)-1].Sequence + 1
		}
		// Refresh binding after Enqueue updated NextSequence on disk.
		if updated, err := sr.daemon.store.GetSession(sr.binding.ConversationID); err == nil && updated != nil && updated.NextSequence > sr.binding.NextSequence {
			sr.binding.NextSequence = updated.NextSequence
		}
		sr.triggerFlush()
	}
}

// ClearSupersededForNewTurn clears a stale Superseded flag when a brand-new user turn begins
// (e.g. after a missed Stop hook or daemon restart), advancing past any unuploaded aborted steps
// so they are not replayed. Returns false if the current invocation still belongs to the
// superseded turn (or lacks a new user input), in which case the caller must terminate it.
func (sr *SessionRuntime) ClearSupersededForNewTurn(invocationNum int, lastUserInput, transcriptPath string) bool {
	sr.syncMu.Lock()
	defer sr.syncMu.Unlock()

	sr.mu.Lock()
	defer sr.mu.Unlock()

	if !sr.binding.Superseded {
		return true
	}
	trimmed := strings.TrimSpace(lastUserInput)
	if invocationNum != 0 || trimmed == "" {
		return false
	}

	tp := strings.TrimSpace(transcriptPath)
	if tp != "" {
		sr.binding.TranscriptPath = tp
	} else {
		tp = sr.binding.TranscriptPath
	}
	if tp != "" {
		if _, newOffset, newLastStep, err := transcript.ReadIncremental(tp, sr.binding.LastTranscriptOffset, sr.binding.LastStepIndex); err == nil {
			sr.binding.LastTranscriptOffset = newOffset
			sr.binding.LastStepIndex = newLastStep
		}
	}
	sr.binding.Superseded = false
	sr.binding.ActiveTurnSeq = nil
	sr.lastTurnPrompt = ""
	_ = sr.daemon.store.SaveSession(sr.binding)
	return true
}

func (sr *SessionRuntime) refreshMetadata(callerPID int, transcriptPath string) {
	sr.mu.Lock()
	defer sr.mu.Unlock()
	changed := false
	if callerPID > 0 && sr.binding.OwnerPID != callerPID {
		sr.binding.OwnerPID = callerPID
		changed = true
	}
	if transcriptPath != "" && sr.binding.TranscriptPath == "" {
		sr.binding.TranscriptPath = transcriptPath
		changed = true
	}
	if changed {
		_ = sr.daemon.store.SaveSession(sr.binding)
	}
}

// SyncTranscript incrementally reads Antigravity's transcript JSONL and enqueues new steps.
func (sr *SessionRuntime) SyncTranscript(transcriptPath string, endTurn bool) {
	sr.syncMu.Lock()
	defer sr.syncMu.Unlock()

	sr.mu.Lock()
	if transcriptPath != "" {
		sr.binding.TranscriptPath = transcriptPath
	} else {
		transcriptPath = sr.binding.TranscriptPath
	}
	offset := sr.binding.LastTranscriptOffset
	lastStep := sr.binding.LastStepIndex
	checkoutDir := sr.binding.CheckoutDir
	convID := sr.binding.ConversationID
	superseded := sr.binding.Superseded
	lastPrompt := sr.lastTurnPrompt
	parentExt := ""
	if sr.binding.ParentConversationID != "" {
		if pSess, _ := sr.daemon.store.GetSession(sr.binding.ParentConversationID); pSess != nil {
			parentExt = pSess.ExternalID
		}
	}
	sr.mu.Unlock()

	if superseded {
		var (
			newOffset   int64
			newLastStep int
			readErr     error
		)
		if transcriptPath != "" {
			_, newOffset, newLastStep, readErr = transcript.ReadIncremental(transcriptPath, offset, lastStep)
		}
		sr.mu.Lock()
		if transcriptPath != "" && readErr == nil {
			sr.binding.LastTranscriptOffset = newOffset
			sr.binding.LastStepIndex = newLastStep
		}
		if endTurn {
			sr.binding.Superseded = false
			sr.binding.ActiveTurnSeq = nil
			sr.lastTurnPrompt = ""
		}
		sr.binding.LastActivityAt = time.Now().UTC()
		_ = sr.daemon.store.SaveSession(sr.binding)
		sr.mu.Unlock()
		return
	}

	var (
		updates     []protocol.Update
		hasNewRead  bool
		newOffset   int64
		newLastStep int
	)
	if transcriptPath != "" {
		var steps []transcript.Step
		var readErr error
		steps, newOffset, newLastStep, readErr = transcript.ReadIncremental(transcriptPath, offset, lastStep)
		if readErr == nil && (len(steps) > 0 || newOffset != offset) {
			hasNewRead = true
			// Skip duplicate USER_INPUT if we already recorded it directly in BeginTurn.
			filtered := make([]transcript.Step, 0, len(steps))
			for _, st := range steps {
				if st.Type == "USER_INPUT" {
					txt := transcript.ExtractUserText(st.Content)
					if txt != "" && txt == lastPrompt {
						continue
					}
				}
				filtered = append(filtered, st)
			}
			updates = transcript.TranslateSteps(filtered, checkoutDir, parentExt, sr.tracker)
		}
	}

	sr.mu.Lock()
	if hasNewRead {
		sr.binding.LastTranscriptOffset = newOffset
		sr.binding.LastStepIndex = newLastStep
	}
	if sr.binding.Superseded {
		if endTurn {
			sr.binding.Superseded = false
			sr.binding.ActiveTurnSeq = nil
			sr.lastTurnPrompt = ""
		}
		sr.binding.LastActivityAt = time.Now().UTC()
		_ = sr.daemon.store.SaveSession(sr.binding)
		sr.mu.Unlock()
		return
	}

	var turnSeq *int64
	if sr.binding.ActiveTurnSeq != nil {
		v := *sr.binding.ActiveTurnSeq
		turnSeq = &v
	}
	if endTurn && turnSeq != nil {
		updates = append(updates, protocol.NewStateUpdate("idle"))
	}
	if len(updates) > 0 {
		if recs, err := sr.daemon.store.Enqueue(convID, updates, turnSeq); err == nil && len(recs) > 0 {
			sr.binding.NextSequence = recs[len(recs)-1].Sequence + 1
		}
		if updated, err := sr.daemon.store.GetSession(convID); err == nil && updated != nil && updated.NextSequence > sr.binding.NextSequence {
			sr.binding.NextSequence = updated.NextSequence
		}
	}
	if endTurn {
		sr.binding.ActiveTurnSeq = nil
		sr.lastTurnPrompt = ""
	}
	sr.binding.LastActivityAt = time.Now().UTC()
	_ = sr.daemon.store.SaveSession(sr.binding)
	sr.mu.Unlock()

	sr.triggerFlush()
}

// Summary returns a thread-safe snapshot of this session runtime.
func (sr *SessionRuntime) Summary() SessionSummary {
	sr.mu.Lock()
	defer sr.mu.Unlock()
	pending, _ := sr.daemon.store.Pending(sr.binding.ConversationID)
	cp := *sr.binding
	var chList []delta.WatchChild
	for _, ch := range sr.children {
		chList = append(chList, ch)
	}
	return SessionSummary{
		Binding:       &cp,
		PendingCount:  len(pending),
		Watching:      sr.watchProc != nil,
		Mounted:       sr.mountProc != nil,
		ExternalMount: sr.binding.ExternalMount,
		ManagedBy:     sr.binding.ExternalManagedBy,
		Presence:      append([]delta.ThreadUser(nil), sr.presence...),
		Worktrees:     append([]delta.WatchWorktree(nil), sr.worktrees...),
		Children:      chList,
	}
}
