package delta

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// ParseWatchEvent decodes one NDJSON line emitted by `delta --json thread watch`.
// Unknown event types return (nil, nil) for forward compatibility with newer CLI versions.
func ParseWatchEvent(line string) (*WatchEvent, error) {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" {
		return nil, nil
	}
	var rawMap map[string]json.RawMessage
	if err := json.Unmarshal([]byte(trimmed), &rawMap); err != nil {
		return nil, fmt.Errorf("parse watch line: %w", err)
	}
	if ce := extractEnvelopeError([]byte(trimmed)); ce != nil {
		return &WatchEvent{Type: "error", Error: ce}, nil
	}
	var typeField string
	if rawType, ok := rawMap["type"]; ok {
		if err := json.Unmarshal(rawType, &typeField); err != nil {
			return nil, fmt.Errorf("watch event type is not a string: %w", err)
		}
	}
	switch typeField {
	case "ready", "item", "item.append", "remove", "live", "turn",
		"producer.turn", "presence", "children", "child", "child.remove",
		"worktrees", "comment", "comment.remove":
	default:
		if typeField != "" {
			return nil, nil
		}
		return nil, fmt.Errorf("watch event missing type")
	}

	var ev WatchEvent
	if err := json.Unmarshal([]byte(trimmed), &ev); err != nil {
		return nil, fmt.Errorf("decode %s watch event: %w", typeField, err)
	}
	switch ev.Type {
	case "ready":
		if ev.ThreadID == "" {
			return nil, fmt.Errorf("ready event missing thread_id")
		}
	case "item":
		if ev.Item == nil || ev.Item.ID == "" || ev.Item.Kind == "" {
			return nil, fmt.Errorf("item event malformed")
		}
	case "item.append":
		if ev.ID == "" {
			return nil, fmt.Errorf("item.append event missing id")
		}
	case "remove", "comment.remove":
		if ev.ID == "" {
			return nil, fmt.Errorf("%s event missing id", ev.Type)
		}
	case "producer.turn":
		if ev.Sequence <= 0 || (ev.Status != "running" && ev.Status != "finished" && ev.Status != "superseded") {
			return nil, fmt.Errorf("producer.turn event malformed")
		}
	case "child":
		if ev.Child == nil || ev.Child.ThreadID == "" || ev.Child.Reference == "" {
			return nil, fmt.Errorf("child event malformed")
		}
	case "child.remove":
		if ev.ThreadID == "" {
			return nil, fmt.Errorf("child.remove event missing thread_id")
		}
	case "comment":
		if ev.Comment == nil || ev.Comment.ID == "" {
			return nil, fmt.Errorf("comment event malformed")
		}
	}
	return &ev, nil
}

// WatchOptions configures `delta --json thread watch`.
type WatchOptions struct {
	Thread      string
	Source      string
	ExternalID  string
	Participate string
	OwnerPID    int
}

// WatchProcess manages a running `delta --json thread watch` subprocess.
type WatchProcess struct {
	cmd    *exec.Cmd
	events chan WatchEvent
	done   chan error

	stopOnce sync.Once
}

// StartWatch spawns `delta --json thread watch` and begins streaming WatchEvents.
func (c *Client) StartWatch(ctx context.Context, opts WatchOptions) (*WatchProcess, error) {
	args := []string{"--json", "thread", "watch", opts.Thread}
	if opts.Source != "" {
		args = append(args, "--source", opts.Source)
	}
	if opts.ExternalID != "" {
		args = append(args, "--external-id", opts.ExternalID)
	}
	if opts.Participate != "" {
		args = append(args, "--participate", opts.Participate)
	}
	if opts.OwnerPID > 0 {
		args = append(args, "--owner-pid", strconv.Itoa(opts.OwnerPID))
	}

	cmd := exec.Command(c.BinPath, args...)
	if len(c.Env) > 0 {
		cmd.Env = append(os.Environ(), c.Env...)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("watch stdout pipe: %w", err)
	}
	var stderr strings.Builder
	cmd.Stderr = &stderr

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start delta thread watch: %w", err)
	}

	wp := &WatchProcess{
		cmd:    cmd,
		events: make(chan WatchEvent, 128),
		done:   make(chan error, 1),
	}

	go func() {
		<-ctx.Done()
		_ = wp.Stop(2 * time.Second)
	}()

	go func() {
		defer close(wp.events)
		reader := bufio.NewReaderSize(stdout, 64*1024)
		for {
			line, readErr := reader.ReadString('\n')
			if strings.TrimSpace(line) != "" {
				ev, parseErr := ParseWatchEvent(line)
				if parseErr != nil {
					wp.events <- WatchEvent{
						Type: "error",
						Error: &CommandError{
							Code:    "invalid_watch_event",
							Message: parseErr.Error(),
						},
					}
				} else if ev != nil {
					wp.events <- *ev
				}
			}
			if readErr != nil {
				if !errors.Is(readErr, io.EOF) {
					wp.events <- WatchEvent{
						Type: "error",
						Error: &CommandError{
							Code:    "process_failed",
							Message: readErr.Error(),
						},
					}
				}
				break
			}
		}
		waitErr := cmd.Wait()
		if waitErr != nil && stderr.Len() > 0 {
			waitErr = fmt.Errorf("%w: %s", waitErr, strings.TrimSpace(stderr.String()))
		}
		wp.done <- waitErr
		close(wp.done)
	}()

	return wp, nil
}

// Events returns the stream of WatchEvents. It closes when the watch exits.
func (w *WatchProcess) Events() <-chan WatchEvent {
	return w.events
}

// Done returns a channel that receives the process exit error when watch stops.
func (w *WatchProcess) Done() <-chan error {
	return w.done
}

// Stop sends SIGTERM to the watch process and waits up to gracePeriod before SIGKILL.
func (w *WatchProcess) Stop(gracePeriod time.Duration) error {
	var stopErr error
	w.stopOnce.Do(func() {
		if w.cmd == nil || w.cmd.Process == nil {
			return
		}
		_ = w.cmd.Process.Signal(syscall.SIGTERM)
		if gracePeriod <= 0 {
			gracePeriod = 2 * time.Second
		}
		select {
		case err, ok := <-w.done:
			if ok {
				stopErr = err
			}
		case <-time.After(gracePeriod):
			_ = w.cmd.Process.Kill()
			if err, ok := <-w.done; ok {
				stopErr = err
			}
		}
	})
	return stopErr
}
