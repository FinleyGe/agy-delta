package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"syscall"
	"time"

	"github.com/finleyge/agy-delta/internal/daemon"
	"github.com/finleyge/agy-delta/internal/delta"
	"github.com/finleyge/agy-delta/internal/hook"
	"github.com/finleyge/agy-delta/internal/join"
	"github.com/finleyge/agy-delta/internal/mcp"
	"github.com/finleyge/agy-delta/internal/sidecar"
	"github.com/finleyge/agy-delta/internal/store"
)

const version = "0.1.0"

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(2)
	}

	sub := os.Args[1]
	args := os.Args[2:]

	switch sub {
	case "version", "--version", "-v":
		fmt.Printf("agy-delta %s (contract %d..%d)\n", version, delta.PluginContractMin, delta.PluginContractMax)
	case "help", "-h", "--help":
		printUsage()
	case "hook":
		runHook(args)
	case "mcp":
		runMCP()
	case "daemon":
		runDaemon()
	case "join":
		runJoin(args)
	case "sidecar":
		runSidecar(args)
	case "doctor":
		runDoctor()
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n\n", sub)
		printUsage()
		os.Exit(2)
	}
}

func printUsage() {
	fmt.Print(`agy-delta - Delta collaboration plugin for Antigravity CLI & Desktop

Usage:
  agy-delta <command> [flags]

Commands:
  hook      Handle an Antigravity lifecycle hook event on stdin/stdout
  mcp       Run the stdio MCP server exposing Delta & worktree tools
  daemon    Run the background multiplex daemon (Unix socket IPC)
  join      Mount a shared Delta thread and launch agy inside it
  sidecar   Run the Desktop 2.0 Sidecar HTTP UI panel
  doctor    Verify Delta CLI, contract version, agy CLI, and daemon health
  version   Print version and supported Delta contract range
`)
}

func runHook(args []string) {
	fs := flag.NewFlagSet("hook", flag.ContinueOnError)
	event := fs.String("event", "", "Hook event name fallback")
	if err := fs.Parse(args); err != nil {
		for _, arg := range args {
			if arg == "PreToolUse" {
				fmt.Fprintln(os.Stdout, `{"decision":"allow"}`)
				return
			}
		}
		fmt.Fprintln(os.Stdout, "{}")
		return
	}
	selfBin, _ := os.Executable()
	_ = hook.Run(context.Background(), *event, os.Stdin, os.Stdout, store.ResolveDataDir(), selfBin)
}

func runMCP() {
	selfBin, _ := os.Executable()
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	srv := mcp.NewServer(store.ResolveDataDir(), selfBin, nil)
	if err := srv.Serve(ctx, os.Stdin, os.Stdout); err != nil && ctx.Err() == nil {
		fmt.Fprintf(os.Stderr, "mcp error: %v\n", err)
		os.Exit(1)
	}
}

func runDaemon() {
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	d, err := daemon.New(daemon.Config{DataDir: store.ResolveDataDir()})
	if err != nil {
		fmt.Fprintf(os.Stderr, "daemon init failed: %v\n", err)
		os.Exit(1)
	}
	if err := d.Serve(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "daemon serve failed: %v\n", err)
		os.Exit(1)
	}
}

func runJoin(args []string) {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" {
		fmt.Println("Usage: agy-delta join <delta-link-or-thread-id> [-- <agy-args>...]")
		if len(args) == 0 {
			os.Exit(2)
		}
		return
	}
	link := args[0]
	agyArgs := args[1:]
	if len(agyArgs) > 0 && agyArgs[0] == "--" {
		agyArgs = agyArgs[1:]
	}
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	if err := join.Run(ctx, join.Options{
		Link:    link,
		AgyArgs: agyArgs,
		DataDir: store.ResolveDataDir(),
	}); err != nil {
		fmt.Fprintf(os.Stderr, "join failed: %v\n", err)
		os.Exit(1)
	}
}

func runSidecar(args []string) {
	fs := flag.NewFlagSet("sidecar", flag.ExitOnError)
	addr := fs.String("addr", "", "Listen address (default 127.0.0.1:17420 or AGY_DELTA_UI_ADDR)")
	_ = fs.Parse(args)

	selfBin, _ := os.Executable()
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	srv := sidecar.NewServer(store.ResolveDataDir(), selfBin, nil)
	if err := srv.Serve(ctx, *addr); err != nil {
		fmt.Fprintf(os.Stderr, "sidecar error: %v\n", err)
		os.Exit(1)
	}
}

func runDoctor() {
	fmt.Printf("agy-delta:  %s (supported Delta contract %d..%d)\n", version, delta.PluginContractMin, delta.PluginContractMax)
	dataDir := store.ResolveDataDir()
	fmt.Printf("dataDir:    %s\n", dataDir)
	fmt.Printf("socketPath: %s\n", store.SocketPath(dataDir))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	dc, err := delta.NewClient("")
	if err != nil {
		fmt.Printf("delta CLI:  MISSING (%v)\n", err)
	} else {
		fmt.Printf("delta CLI:  %s\n", dc.BinPath)
		c, cErr := dc.Contract(ctx)
		if cErr != nil {
			fmt.Printf("contract:   ERROR (%v)\n", cErr)
		} else if vErr := delta.ValidateContract(c); vErr != nil {
			fmt.Printf("contract:   INCOMPATIBLE (min=%d max=%d: %v)\n", c.Min, c.Max, vErr)
		} else {
			neg, _ := delta.NegotiateContract(c)
			fmt.Printf("contract:   OK (cli=%d..%d, negotiated=%d)\n", c.Min, c.Max, neg)
		}
		if auth, aErr := dc.AuthStatus(ctx); aErr != nil {
			fmt.Printf("delta auth: WARN (%v)\n", aErr)
		} else {
			fmt.Printf("delta auth: OK (%v)\n", auth)
		}
	}

	if agyPath, err := exec.LookPath("agy"); err != nil {
		fmt.Printf("agy CLI:    NOT IN PATH (%v)\n", err)
	} else {
		fmt.Printf("agy CLI:    %s\n", agyPath)
	}

	ipc := daemon.NewIPCClient(dataDir)
	if ipc.Healthy(ctx) {
		fmt.Println("daemon:     RUNNING")
	} else {
		fmt.Println("daemon:     NOT RUNNING (starts automatically on first hook/MCP call)")
	}
}
