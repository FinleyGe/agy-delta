package delta

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/finleyge/agy-delta/internal/protocol"
)

func buildFakeDeltaScript(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	logFile := filepath.Join(dir, "calls.log")
	scriptPath := filepath.Join(dir, "delta")

	script := `#!/bin/sh
LOG="` + logFile + `"
printf '%s\n' "$*" >> "$LOG"

# Strip leading --json if present
if [ "$1" = "--json" ]; then
  shift
fi

case "$1 $2" in
  "thread contract")
    echo '{"operation":"contract","min":8,"max":13}'
    exit 0
    ;;
  "thread create")
    echo '{"thread_id":"thread_test_1","reference":"thread_test_1","url":"https://delta.dev/join/thread_test_1"}'
    exit 0
    ;;
  "thread status")
    echo '{"operation":"status","thread_id":"thread_test_1","url":"https://delta.dev/join/thread_test_1","title":"Test","access":{"state":"granted","is_owner":true},"visibility":"organization","upload":null,"worktrees":{"status":"available","items":[]},"producer":{"source":"antigravity","external_id":"conv-1","next_sequence":1,"turn":null}}'
    exit 0
    ;;
  "thread append")
    shift 2
    THREAD="$1"
    # Read stdin lines; record seq 1 as recorded, seq 2 as duplicate, seq 3 as fenced + error
    while IFS= read -r line; do
      seq=$(printf '%s' "$line" | sed -n 's/.*"sequence":\([0-9]*\).*/\1/p')
      if [ "$seq" = "1" ]; then
        echo "{\"operation\":\"appended\",\"thread_id\":\"$THREAD\",\"sequence\":1,\"next_sequence\":2,\"duplicate\":false,\"version\":\"v1\",\"disposition\":\"recorded\",\"turn_sequence\":null}"
      elif [ "$seq" = "2" ]; then
        echo "{\"operation\":\"appended\",\"thread_id\":\"$THREAD\",\"sequence\":2,\"next_sequence\":3,\"duplicate\":true,\"version\":\"v1\",\"disposition\":\"duplicate\",\"turn_sequence\":2}"
      elif [ "$seq" = "3" ]; then
        echo "{\"operation\":\"appended\",\"thread_id\":\"$THREAD\",\"sequence\":3,\"next_sequence\":4,\"duplicate\":false,\"version\":\"v1\",\"disposition\":\"fenced\",\"turn_sequence\":2}"
      elif [ "$seq" = "99" ]; then
        echo '{"error":{"code":"reload_required","message":"conflict offline","retryable":false}}'
        exit 1
      fi
    done
    exit 0
    ;;
  "thread watch")
    echo '{"type":"ready","thread_id":"thread_test_1","producer":{"source":"antigravity","external_id":"conv-1","next_sequence":2,"turn":null}}'
    echo '{"type":"future_unknown_event","foo":"bar"}'
    echo '{"type":"item","item":{"id":"it_1","kind":"user_message","after_id":null,"turn_id":null,"author":{"user_id":"u1","name":"Ada"},"created_at":100,"open":false,"content":{"text":"Hello teammate"}}}'
    echo '{"type":"live"}'
    echo '{"type":"producer.turn","sequence":2,"status":"superseded"}'
    sleep 5 &
    SPID=$!
    trap "kill $SPID 2>/dev/null; exit 0" TERM INT
    wait $SPID
    exit 0
    ;;
  "thread mount")
    echo '{"operation":"mounted","thread_id":"thread_test_1","owner":"owner-1","directory":"/tmp/mounted-dir","worktrees":[{"reference":"wt_1","name":"repo","directory":"/tmp/mounted-dir/repo","state":"attached"}]}'
    sleep 5 &
    SPID=$!
    trap "kill $SPID 2>/dev/null; exit 0" TERM INT
    wait $SPID
    exit 0
    ;;
  "worktree create")
    echo '{"reference":"wt_created_1"}'
    exit 0
    ;;
  "worktree list")
    echo '[{"reference":"wt_created_1","directory":"/tmp/repo"}]'
    exit 0
    ;;
  "worktree attach"|"worktree detach"|"worktree diff"|"worktree merge"|"worktree separate"|"thread share"|"thread unshare"|"thread stop"|"thread discard"|"thread merge")
    echo '{"ok":true}'
    exit 0
    ;;
  "thread invite")
    echo '{"thread_id":"thread_test_1","results":[{"email":"ada@example.com","status":"invited"}]}'
    exit 0
    ;;
  "thread fork")
    echo '{"thread_id":"thread_fork_1"}'
    exit 0
    ;;
  "thread list")
    echo '[{"id":"thread_root_1","name":"Root Thread","archived":false,"join_id":"thread_join_root","status":"streaming","created_at_utc":"2026-12-07 09:00:00 UTC","index":1,"generated_title":"Root","summary":"Root summary"}]'
    exit 0
    ;;
  "thread tree")
    echo '{"root_id":"thread_root_1","root_name":"Root Thread","current_id":"thread_root_1","threads":[{"id":"thread_sub_1","parent_id":"thread_root_1","name":"Sub A","kind":"plain","archived":false,"agent_spawned":false,"current":false}],"next_cursor":null}'
    exit 0
    ;;
  "thread search")
    echo '{"query":"test","returned":1,"hits":[{"id":"thread_root_1","name":"Root Thread","local":true}],"notes":[]}'
    exit 0
    ;;
  "thread send")
    MSG=$(cat)
    printf '{"ok":true,"echo":"%s"}\n' "$MSG"
    exit 0
    ;;
  "thread archive"|"thread unarchive")
    echo '{"ok":true}'
    exit 0
    ;;
  "open"*)
    echo '{"ok":true}'
    exit 0
    ;;
  "thread capture")
    echo '{"ok":true}'
    exit 0
    ;;
  "worktree mount")
    echo '{"operation":"mounted","reference":"wt_created_1"}'
    sleep 5 &
    SPID=$!
    trap "kill $SPID 2>/dev/null; exit 0" TERM INT
    wait $SPID
    exit 0
    ;;
  "add"*)
    echo '{"ok":true}'
    exit 0
    ;;
  *)
    echo "{\"error\":{\"code\":\"invalid_invocation\",\"message\":\"unknown cmd: $*\",\"retryable\":false}}"
    exit 1
    ;;
esac
`
	if err := os.WriteFile(scriptPath, []byte(script), 0755); err != nil {
		t.Fatalf("write fake delta: %v", err)
	}
	return scriptPath
}

func TestContractAndErrorClassification(t *testing.T) {
	if err := ValidateContract(Contract{Operation: "contract", Min: 8, Max: 13}); err != nil {
		t.Fatalf("unexpected contract error: %v", err)
	}
	if err := ValidateContract(Contract{Operation: "contract", Min: 1, Max: 7}); err == nil {
		t.Fatalf("expected error for too-old CLI")
	}
	if err := ValidateContract(Contract{Operation: "contract", Min: 14, Max: 15}); err == nil {
		t.Fatalf("expected error for too-new CLI")
	}
	v, err := NegotiateContract(Contract{Operation: "contract", Min: 8, Max: 20})
	if err != nil || v != PluginContractMax {
		t.Fatalf("NegotiateContract = (%d, %v), want (%d, nil)", v, err, PluginContractMax)
	}

	retryTrue := true
	retryFalse := false
	if ClassifyFailure(&CommandError{Code: "network", Retryable: &retryTrue}) != FailureTransient {
		t.Fatalf("expected retryable=true to be transient")
	}
	if ClassifyFailure(&CommandError{Code: "process_failed", Retryable: &retryFalse}) != FailurePermanent {
		t.Fatalf("expected envelope retryable=false to override fallback")
	}
	if ClassifyFailure(&CommandError{Code: "timeout"}) != FailureTransient {
		t.Fatalf("expected local timeout without envelope flag to be transient")
	}
	if !strings.Contains(PermanentFailureAdvice("reload_required", false, ""), "Fork") {
		t.Fatalf("unexpected advice for reload_required")
	}
}

func TestClientWithFakeDelta(t *testing.T) {
	bin := buildFakeDeltaScript(t)
	c, err := NewClient(bin)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	ctx := context.Background()

	contract, err := c.Contract(ctx)
	if err != nil || contract.Min != 8 || contract.Max != 13 {
		t.Fatalf("Contract = (%+v, %v)", contract, err)
	}

	created, err := c.ThreadCreate(ctx, ThreadCreateOptions{Source: SourceID, ExternalID: "conv-1"})
	if err != nil || created.ThreadID != "thread_test_1" {
		t.Fatalf("ThreadCreate = (%+v, %v)", created, err)
	}

	status, err := c.ThreadStatus(ctx, "thread_test_1", SourceID, "conv-1")
	if err != nil || status.Producer == nil || status.Producer.NextSequence != 1 {
		t.Fatalf("ThreadStatus = (%+v, %v)", status, err)
	}

	turn := int64(2)
	recs := []protocol.Record{
		protocol.NewRecord(1, nil, protocol.NewUserMessage("m1", "hi", "")),
		protocol.NewRecord(2, &turn, protocol.NewStateUpdate("running")),
		protocol.NewRecord(3, &turn, protocol.NewAgentMessage("a1", "hello")),
	}
	receipts, err := c.ThreadAppend(ctx, "thread_test_1", SourceID, "conv-1", ProducerName, "server", recs)
	if err != nil || len(receipts) != 3 {
		t.Fatalf("ThreadAppend = (%+v, %v)", receipts, err)
	}
	if receipts[0].Disposition != "recorded" || receipts[1].Disposition != "duplicate" || receipts[2].Disposition != "fenced" {
		t.Fatalf("unexpected dispositions: %+v", receipts)
	}

	// Error envelope path
	_, err = c.ThreadAppend(ctx, "thread_test_1", SourceID, "conv-1", ProducerName, "local", []protocol.Record{
		protocol.NewRecord(99, nil, protocol.NewUserMessage("m99", "fail", "")),
	})
	if err == nil {
		t.Fatalf("expected reload_required error")
	}
	if ClassifyFailure(err) != FailurePermanent {
		t.Fatalf("expected permanent error, got %v", ClassifyFailure(err))
	}

	// Worktree commands
	wt, err := c.WorktreeCreate(ctx, t.TempDir(), "", "")
	if err != nil || wt.Reference != "wt_created_1" {
		t.Fatalf("WorktreeCreate = (%+v, %v)", wt, err)
	}
	if _, err := c.WorktreeAttach(ctx, wt.Reference, "thread_test_1"); err != nil {
		t.Fatalf("WorktreeAttach: %v", err)
	}
	if _, err := c.WorktreeList(ctx, ""); err != nil {
		t.Fatalf("WorktreeList: %v", err)
	}
	if _, err := c.WorktreeDiff(ctx, wt.Reference, "wt_other", ""); err != nil {
		t.Fatalf("WorktreeDiff: %v", err)
	}
	if _, err := c.WorktreeMerge(ctx, "wt_other", wt.Reference, ""); err != nil {
		t.Fatalf("WorktreeMerge: %v", err)
	}
	if _, err := c.WorktreeSeparate(ctx, t.TempDir()); err != nil {
		t.Fatalf("WorktreeSeparate: %v", err)
	}
	if _, err := c.WorktreeDetach(ctx, wt.Reference, "thread_test_1"); err != nil {
		t.Fatalf("WorktreeDetach: %v", err)
	}

	// Capture start & stop
	if err := c.CaptureStart(ctx, "thread_test_1", SourceID, "conv-1", "call-1", os.Getpid(), time.Now()); err != nil {
		t.Fatalf("CaptureStart: %v", err)
	}
	if err := c.CaptureStop(ctx, "thread_test_1", SourceID, "conv-1", "call-1", time.Now()); err != nil {
		t.Fatalf("CaptureStop: %v", err)
	}
}

func TestWatchAndMountProcesses(t *testing.T) {
	bin := buildFakeDeltaScript(t)
	c, err := NewClient(bin)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	wctx, wcancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer wcancel()
	wp, err := c.StartWatch(wctx, WatchOptions{
		Thread:      "thread_test_1",
		Source:      SourceID,
		ExternalID:  "conv-1",
		Participate: ProducerName,
	})
	if err != nil {
		t.Fatalf("StartWatch: %v", err)
	}

	var got []string
	for ev := range wp.Events() {
		got = append(got, ev.Type)
		if ev.Type == "producer.turn" {
			break
		}
	}
	_ = wp.Stop(1 * time.Second)
	raw, _ := json.Marshal(got)
	if !strings.Contains(string(raw), `"ready"`) || !strings.Contains(string(raw), `"item"`) || !strings.Contains(string(raw), `"live"`) || !strings.Contains(string(raw), `"producer.turn"`) {
		t.Fatalf("unexpected watch events sequence: %v", got)
	}

	mctx, mcancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer mcancel()
	mp, err := c.StartThreadMount(mctx, "thread_test_1", "owner-1", true)
	if err != nil {
		t.Fatalf("StartThreadMount: %v", err)
	}
	if mp.ReadyInfo().Directory != "/tmp/mounted-dir" || len(mp.ReadyInfo().Worktrees) != 1 {
		t.Fatalf("unexpected mount ready info: %+v", mp.ReadyInfo())
	}
	if err := mp.Stop(2 * time.Second); err != nil {
		// SIGTERM exit may return nil or signal error depending on shell trap; ensure it exited cleanly.
		t.Logf("mount stop returned: %v", err)
	}
}

func TestThreadCreateTitleWithSource(t *testing.T) {
	dir := t.TempDir()
	logFile := filepath.Join(dir, "args.log")
	bin := filepath.Join(dir, "delta")
	script := `#!/bin/sh
printf '%s\n' "$*" >> "` + logFile + `"
echo '{"thread_id":"thread_test_1"}'
`
	if err := os.WriteFile(bin, []byte(script), 0755); err != nil {
		t.Fatal(err)
	}
	c, err := NewClient(bin)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	if _, err := c.ThreadCreate(ctx, ThreadCreateOptions{
		Source:     SourceID,
		ExternalID: "conv-1",
		Title:      "Should be omitted",
	}); err != nil {
		t.Fatalf("ThreadCreate with Source: %v", err)
	}

	if _, err := c.ThreadCreate(ctx, ThreadCreateOptions{
		Title: "Standalone Title",
	}); err != nil {
		t.Fatalf("ThreadCreate without Source: %v", err)
	}

	logged, err := os.ReadFile(logFile)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(logged)), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 calls, got %d: %q", len(lines), string(logged))
	}
	if strings.Contains(lines[0], "--title") {
		t.Fatalf("expected --title omitted when Source is set, got %q", lines[0])
	}
	if !strings.Contains(lines[0], "--visibility private") {
		t.Fatalf("expected --visibility private defaulted when Source is set without Parent, got %q", lines[0])
	}
	if !strings.Contains(lines[1], "--title Standalone Title") {
		t.Fatalf("expected --title included when Source is empty, got %q", lines[1])
	}
}

func TestThreadTreeSearchSendArchiveAndOpen(t *testing.T) {
	dir := t.TempDir()
	logFile := filepath.Join(dir, "args.log")
	stdinFile := filepath.Join(dir, "stdin.log")
	bin := filepath.Join(dir, "delta")
	script := `#!/bin/sh
printf '%s\n' "$*" >> "` + logFile + `"
if [ "$1" = "--json" ] && [ "$2" = "open" ]; then
  echo '{"error":{"code":"unsupported_json","message":"delta open has no JSON output; omit --json","retryable":false}}'
  exit 1
fi
if [ "$1" = "--json" ]; then
  shift
fi
case "$1 $2" in
  "thread list")
    echo '[{"id":"t_root","name":"Root","archived":false,"join_id":"thread_abc","status":"streaming","created_at_utc":"2026-12-07 09:00:00 UTC","index":1,"generated_title":"Root","summary":"Summary"}]'
    ;;
  "thread tree")
    echo '{"root_id":"t_root","root_name":"Root","current_id":null,"threads":[{"id":"t_sub","parent_id":"t_root","name":"Sub","kind":"plain","archived":false,"agent_spawned":true,"current":false}],"next_cursor":null}'
    ;;
  "thread search")
    echo '{"query":"-is:archived","returned":1,"hits":[{"id":"t_root","name":"Root","local":true}],"notes":[]}'
    ;;
  "thread send")
    cat > "` + stdinFile + `"
    echo '{"ok":true}'
    ;;
  "thread archive"|"thread unarchive")
    echo '{"ok":true}'
    ;;
  "open"*)
    echo '{"ok":true}'
    ;;
  *)
    echo '{"error":{"code":"unknown","message":"unexpected"}}'
    exit 1
    ;;
esac
`
	if err := os.WriteFile(bin, []byte(script), 0755); err != nil {
		t.Fatal(err)
	}
	c, err := NewClient(bin)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	list, err := c.ThreadList(ctx, true)
	if err != nil || len(list) != 1 || list[0].ID != "t_root" {
		t.Fatalf("ThreadList: err=%v list=%+v", err, list)
	}

	tree, err := c.ThreadTree(ctx, "t_root", 0)
	if err != nil || tree.RootID != "t_root" || len(tree.Threads) != 1 || !tree.Threads[0].AgentSpawned {
		t.Fatalf("ThreadTree: err=%v tree=%+v", err, tree)
	}

	searchRes, err := c.ThreadSearch(ctx, ThreadSearchOptions{Query: "-is:archived repo:agy-delta", Local: true, Limit: 20})
	if err != nil || searchRes["returned"] != float64(1) {
		t.Fatalf("ThreadSearch: err=%v res=%+v", err, searchRes)
	}

	if _, err := c.ThreadSend(ctx, "t_sub", "- leading dash\nsecond line", "t_root"); err != nil {
		t.Fatalf("ThreadSend: %v", err)
	}
	gotStdin, err := os.ReadFile(stdinFile)
	if err != nil || string(gotStdin) != "- leading dash\nsecond line" {
		t.Fatalf("ThreadSend stdin mismatch: err=%v got=%q", err, string(gotStdin))
	}

	if _, err := c.ThreadArchive(ctx, "t_sub"); err != nil {
		t.Fatalf("ThreadArchive: %v", err)
	}
	if _, err := c.ThreadUnarchive(ctx, "t_sub"); err != nil {
		t.Fatalf("ThreadUnarchive: %v", err)
	}
	if _, err := c.Open(ctx, "ksQQ12345"); err != nil {
		t.Fatalf("Open thread id: %v", err)
	}
	if _, err := c.Open(ctx, "thread_01abc"); err != nil {
		t.Fatalf("Open join id: %v", err)
	}

	loggedBytes, err := os.ReadFile(logFile)
	if err != nil {
		t.Fatal(err)
	}
	logged := string(loggedBytes)
	if !strings.Contains(logged, "--json thread list --subagents") {
		t.Fatalf("expected --subagents in ThreadList log: %s", logged)
	}
	if !strings.Contains(logged, "--json thread search --local -n 20 -- -is:archived repo:agy-delta") {
		t.Fatalf("expected -- separator before negative search query: %s", logged)
	}
	if !strings.Contains(logged, "--json thread send --from t_root t_sub") {
		t.Fatalf("expected --from in ThreadSend log: %s", logged)
	}
	if !strings.Contains(logged, "open delta://thread/ksQQ12345") || strings.Contains(logged, "--json open") {
		t.Fatalf("expected delta://thread/ normalization without --json: %s", logged)
	}
	if !strings.Contains(logged, "open https://delta.dev/join/thread_01abc") {
		t.Fatalf("expected https://delta.dev/join/ normalization without --json: %s", logged)
	}
}
