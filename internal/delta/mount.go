package delta

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"
)

// MountProcess supervises either `delta worktree mount --existing-checkout`
// or `delta thread mount --owner <owner>`.
type MountProcess struct {
	cmd    *exec.Cmd
	done   chan error
	ready  MountedThread
	raw    string
	mu     sync.Mutex
	closed bool

	stopOnce sync.Once
}

// ReadyInfo returns the parsed MountedThread payload (when started via StartThreadMount).
func (m *MountProcess) ReadyInfo() MountedThread {
	return m.ready
}

// RawReadyLine returns the first JSON line emitted when the mount became ready.
func (m *MountProcess) RawReadyLine() string {
	return m.raw
}

// Done returns a channel closed with the exit error when the mount process exits.
func (m *MountProcess) Done() <-chan error {
	return m.done
}

// PID returns the underlying mount process ID, or 0 if unavailable.
func (m *MountProcess) PID() int {
	if m == nil || m.cmd == nil || m.cmd.Process == nil {
		return 0
	}
	return m.cmd.Process.Pid
}

// StartWorktreeMountExisting starts `delta --json worktree mount <ref> <dir> --existing-checkout`
// and waits for the ready JSON line before returning.
func (c *Client) StartWorktreeMountExisting(ctx context.Context, reference, dir string) (*MountProcess, error) {
	args := []string{"--json", "worktree", "mount", reference, dir, "--existing-checkout"}
	return c.startMountProcess(ctx, args, "")
}

// StartThreadMount starts `delta --json thread mount <thread> --owner <owner> [--join]`
// and waits for the ready JSON line with `operation: "mounted"`.
func (c *Client) StartThreadMount(ctx context.Context, thread, owner string, join bool) (*MountProcess, error) {
	args := []string{"--json", "thread", "mount", thread, "--owner", owner}
	if join {
		args = append(args, "--join")
	}
	return c.startMountProcess(ctx, args, owner)
}

func (c *Client) startMountProcess(ctx context.Context, args []string, expectedOwner string) (*MountProcess, error) {
	cmd := exec.Command(c.BinPath, args...)
	if len(c.Env) > 0 {
		cmd.Env = append(os.Environ(), c.Env...)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("mount stdout pipe: %w", err)
	}
	var stderr strings.Builder
	cmd.Stderr = &stderr

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start delta mount: %w", err)
	}

	mp := &MountProcess{
		cmd:  cmd,
		done: make(chan error, 1),
	}

	readyCh := make(chan error, 1)
	go func() {
		reader := bufio.NewReaderSize(stdout, 64*1024)
		line, readErr := reader.ReadString('\n')
		trimmed := strings.TrimSpace(line)
		if trimmed != "" {
			if ce := extractEnvelopeError([]byte(trimmed)); ce != nil {
				readyCh <- ce
			} else if expectedOwner != "" {
				var mounted MountedThread
				if uErr := json.Unmarshal([]byte(trimmed), &mounted); uErr != nil {
					readyCh <- fmt.Errorf("decode thread mount ready line %q: %w", trimmed, uErr)
				} else if mounted.Operation != "mounted" || mounted.ThreadID == "" || mounted.Owner != expectedOwner || mounted.Directory == "" {
					readyCh <- fmt.Errorf("unexpected thread mount payload: %s", trimmed)
				} else {
					mp.ready = mounted
					mp.raw = trimmed
					readyCh <- nil
				}
			} else {
				mp.raw = trimmed
				readyCh <- nil
			}
		} else if readErr != nil {
			msg := strings.TrimSpace(stderr.String())
			if msg == "" {
				msg = readErr.Error()
			}
			readyCh <- &CommandError{Code: "process_failed", Message: fmt.Sprintf("mount exited before ready: %s", msg)}
		} else {
			readyCh <- fmt.Errorf("mount closed without ready line")
		}

		// Drain any remaining stdout until process exits.
		for {
			if _, err := reader.ReadString('\n'); err != nil {
				break
			}
		}
		waitErr := cmd.Wait()
		mp.mu.Lock()
		mp.closed = true
		mp.mu.Unlock()
		mp.done <- waitErr
		close(mp.done)
	}()

	select {
	case err := <-readyCh:
		if err != nil {
			_ = mp.Stop(2 * time.Second)
			return nil, err
		}
		return mp, nil
	case <-ctx.Done():
		_ = mp.Stop(2 * time.Second)
		return nil, fmt.Errorf("timed out waiting for delta mount ready: %w", ctx.Err())
	}
}

// Stop sends SIGTERM so Delta can upload pending local edits before cleaning up checkouts.
func (m *MountProcess) Stop(gracePeriod time.Duration) error {
	if m == nil {
		return nil
	}
	var stopErr error
	m.stopOnce.Do(func() {
		if m.cmd == nil || m.cmd.Process == nil {
			return
		}
		m.mu.Lock()
		closed := m.closed
		m.mu.Unlock()
		if closed {
			return
		}
		_ = m.cmd.Process.Signal(syscall.SIGTERM)
		if gracePeriod <= 0 {
			gracePeriod = 10 * time.Second
		}
		select {
		case err, ok := <-m.done:
			if ok {
				stopErr = err
			}
		case <-time.After(gracePeriod):
			_ = m.cmd.Process.Kill()
			if err, ok := <-m.done; ok {
				stopErr = err
			}
		}
	})
	return stopErr
}
