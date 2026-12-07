package sidecar

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/finleyge/agy-delta/internal/daemon"
	"github.com/finleyge/agy-delta/internal/store"
)

//go:embed web/*
var webFS embed.FS

// DefaultAddr is the default localhost bind address for the Desktop 2.0 Sidecar panel.
const DefaultAddr = "127.0.0.1:17420"

// Server serves the embedded Sidecar web UI and proxies `/api/*` requests to the daemon Unix socket.
type Server struct {
	client  *daemon.IPCClient
	dataDir string
	selfBin string
}

// NewServer constructs a Sidecar HTTP Server.
func NewServer(dataDir, selfBin string, client *daemon.IPCClient) *Server {
	if dataDir == "" {
		dataDir = store.ResolveDataDir()
	}
	if client == nil {
		client = daemon.NewIPCClient(dataDir)
	}
	return &Server{
		client:  client,
		dataDir: dataDir,
		selfBin: selfBin,
	}
}

// Handler returns the HTTP handler for the Sidecar web panel and `/api/*` proxy.
func (s *Server) Handler() http.Handler {
	sub, _ := fs.Sub(webFS, "web")
	fileSrv := http.FileServer(http.FS(sub))

	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintln(w, `{"ok":true}`)
	})
	mux.HandleFunc("/api/", s.proxyToDaemon)
	mux.Handle("/", fileSrv)
	return mux
}

func (s *Server) proxyToDaemon(w http.ResponseWriter, r *http.Request) {
	if s.client.SocketPath != "" {
		if err := s.client.EnsureDaemon(r.Context(), s.selfBin); err != nil {
			http.Error(w, fmt.Sprintf(`{"error":%q}`, err.Error()), http.StatusServiceUnavailable)
			return
		}
	}

	targetURL := "http://unix" + r.URL.RequestURI()
	req, err := http.NewRequestWithContext(r.Context(), r.Method, targetURL, r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	req.Header = r.Header.Clone()

	// Disable client timeout for SSE streams.
	hc := s.client.HTTP
	if strings.HasPrefix(r.URL.Path, "/api/events") {
		hc = &http.Client{Transport: s.client.HTTP.Transport}
	}

	resp, err := hc.Do(req)
	if err != nil {
		http.Error(w, fmt.Sprintf(`{"error":%q}`, err.Error()), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	for k, vals := range resp.Header {
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)

	if flusher, ok := w.(http.Flusher); ok && strings.HasPrefix(r.URL.Path, "/api/events") {
		buf := make([]byte, 4096)
		for {
			n, rErr := resp.Body.Read(buf)
			if n > 0 {
				_, _ = w.Write(buf[:n])
				flusher.Flush()
			}
			if rErr != nil {
				break
			}
		}
		return
	}
	_, _ = io.Copy(w, resp.Body)
}

// Serve binds addr (or fallback ephemeral port if occupied) and serves until ctx is cancelled.
func (s *Server) Serve(ctx context.Context, addr string) error {
	if addr == "" {
		if envAddr := strings.TrimSpace(os.Getenv("AGY_DELTA_UI_ADDR")); envAddr != "" {
			addr = envAddr
		} else {
			addr = DefaultAddr
		}
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		ln, err = net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return fmt.Errorf("listen sidecar ui: %w", err)
		}
	}
	fmt.Printf("agy-delta sidecar UI listening at http://%s\n", ln.Addr().String())

	srv := &http.Server{Handler: s.Handler()}
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	err = srv.Serve(ln)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
