package join

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/finleyge/agy-delta/internal/delta"
	"github.com/finleyge/agy-delta/internal/store"
)

func TestJoinRunMountsLaunchesAndCleansUp(t *testing.T) {
	dir := t.TempDir()
	mountDir := filepath.Join(dir, "mounted-checkout")
	_ = os.MkdirAll(mountDir, 0755)
	markerFile := filepath.Join(dir, "unmounted.txt")
	agyOut := filepath.Join(dir, "agy_pwd.txt")

	fakeDelta := filepath.Join(dir, "delta")
	deltaScript := `#!/bin/sh
if [ "$1" = "--json" ]; then shift; fi
case "$1 $2" in
  "thread contract")
    echo '{"operation":"contract","min":8,"max":13}'
    exit 0
    ;;
  "thread mount")
    echo '{"operation":"mounted","thread_id":"thread_j1","owner":"owner-test","directory":"` + mountDir + `","worktrees":[{"reference":"wt1","name":"repo","directory":"` + mountDir + `","state":"attached"}]}'
    sleep 10 &
    SPID=$!
    trap "echo stopped > ` + markerFile + `; kill $SPID 2>/dev/null; exit 0" TERM INT
    wait $SPID
    exit 0
    ;;
esac
`
	if err := os.WriteFile(fakeDelta, []byte(deltaScript), 0755); err != nil {
		t.Fatal(err)
	}

	fakeAgy := filepath.Join(dir, "agy")
	agyScript := `#!/bin/sh
pwd > "` + agyOut + `"
printf '%s\n' "$*" >> "` + agyOut + `"
exit 0
`
	if err := os.WriteFile(fakeAgy, []byte(agyScript), 0755); err != nil {
		t.Fatal(err)
	}

	dc, err := delta.NewClient(fakeDelta)
	if err != nil {
		t.Fatal(err)
	}
	dataDir := filepath.Join(dir, "data")

	err = Run(context.Background(), Options{
		Link:    "https://delta.dev/join/thread_j1",
		AgyBin:  fakeAgy,
		AgyArgs: []string{"--continue"},
		DataDir: dataDir,
		Delta:   dc,
		Owner:   "owner-test",
	})
	if err != nil {
		t.Fatalf("join.Run: %v", err)
	}

	gotPwd, err := os.ReadFile(agyOut)
	if err != nil {
		t.Fatalf("read agyOut: %v", err)
	}
	if !strings.Contains(string(gotPwd), filepath.Base(mountDir)) || !strings.Contains(string(gotPwd), "--continue") {
		t.Fatalf("unexpected agy execution output: %s", string(gotPwd))
	}

	if _, err := os.Stat(markerFile); err != nil {
		t.Fatalf("expected mount process to receive SIGTERM cleanup, stat err: %v", err)
	}

	st, err := store.New(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	pj, err := st.MatchPendingJoin(mountDir, "conv-joined-1")
	if err != nil || pj == nil || pj.ThreadID != "thread_j1" {
		t.Fatalf("expected PendingJoin recorded for %s, got (%+v, %v)", mountDir, pj, err)
	}
}
