package join

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"syscall"
	"time"

	"github.com/finleyge/agy-delta/internal/delta"
	"github.com/finleyge/agy-delta/internal/store"
)

// Options configures `agy-delta join <link>`.
type Options struct {
	Link    string
	AgyBin  string
	AgyArgs []string
	DataDir string
	Delta   *delta.Client
	Owner   string
}

// Run mounts the Delta thread, registers a PendingJoin for SessionStart auto-binding,
// launches `agy` inside the mounted directory, and cleanly stops the mount on exit.
func Run(ctx context.Context, opts Options) error {
	if opts.Link == "" {
		return fmt.Errorf("delta thread link or ID is required")
	}
	dc := opts.Delta
	if dc == nil {
		var err error
		dc, err = delta.NewClient("")
		if err != nil {
			return err
		}
	}
	cctx, ccancel := context.WithTimeout(ctx, 5*time.Second)
	contract, err := dc.Contract(cctx)
	ccancel()
	if err != nil {
		return fmt.Errorf("check delta contract: %w", err)
	}
	if err := delta.ValidateContract(contract); err != nil {
		return err
	}

	st, err := store.New(opts.DataDir)
	if err != nil {
		return err
	}

	owner := opts.Owner
	if owner == "" {
		owner = fmt.Sprintf("agy-cli-%d", time.Now().UnixNano())
	}

	mctx, mcancel := context.WithTimeout(ctx, 30*time.Second)
	mp, err := dc.StartThreadMount(mctx, opts.Link, owner, true)
	mcancel()
	if err != nil {
		return fmt.Errorf("mount thread %s: %w", opts.Link, err)
	}
	defer func() {
		_ = mp.Stop(10 * time.Second)
	}()

	ready := mp.ReadyInfo()
	if err := st.SavePendingJoin(store.PendingJoin{
		ThreadID:  ready.ThreadID,
		ShareLink: opts.Link,
		Owner:     owner,
		Directory: ready.Directory,
		Worktrees: ready.Worktrees,
		MountPID:  mp.PID(),
	}); err != nil {
		return fmt.Errorf("save pending join: %w", err)
	}

	agyBin := opts.AgyBin
	if agyBin == "" {
		agyBin, err = exec.LookPath("agy")
		if err != nil {
			return fmt.Errorf("agy CLI not found in PATH: %w", err)
		}
	}

	cmd := exec.Command(agyBin, opts.AgyArgs...)
	cmd.Dir = ready.Directory
	cmd.Stdin = os.Stdin
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	cmd.Env = append(os.Environ(), "AGY_DELTA_DATA_DIR="+st.DataDir())

	if err := cmd.Start(); err != nil {
		return fmt.Errorf("launch %s: %w", agyBin, err)
	}

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	doneCh := make(chan error, 1)
	go func() {
		doneCh <- cmd.Wait()
	}()

	for {
		select {
		case sig := <-sigCh:
			if cmd.Process != nil {
				_ = cmd.Process.Signal(sig)
			}
		case waitErr := <-doneCh:
			return waitErr
		case <-ctx.Done():
			if cmd.Process != nil {
				_ = cmd.Process.Signal(syscall.SIGTERM)
			}
			return <-doneCh
		}
	}
}
