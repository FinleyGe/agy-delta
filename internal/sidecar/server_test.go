package sidecar

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/finleyge/agy-delta/internal/daemon"
)

type handlerTransport struct {
	h http.Handler
}

func (t handlerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	t.h.ServeHTTP(rec, req)
	return rec.Result(), nil
}

func TestSidecarServesUIAndProxiesAPI(t *testing.T) {
	dataDir := t.TempDir()
	d, err := daemon.New(daemon.Config{DataDir: dataDir, IdleTTL: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Shutdown()

	ipc := &daemon.IPCClient{
		DataDir: dataDir,
		HTTP: &http.Client{
			Transport: handlerTransport{h: d.Handler()},
			Timeout:   5 * time.Second,
		},
	}
	srv := NewServer(dataDir, "", ipc)
	h := srv.Handler()

	// 1. Embedded index.html
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Antigravity × Delta") {
		t.Fatalf("GET / = %d: %s", rec.Code, rec.Body.String())
	}

	// 2. Proxied /api/state
	req2 := httptest.NewRequest(http.MethodGet, "/api/state", nil)
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK || !strings.Contains(rec2.Body.String(), `"sessions"`) {
		t.Fatalf("GET /api/state = %d: %s", rec2.Code, rec2.Body.String())
	}
}
