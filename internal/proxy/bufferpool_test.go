package proxy

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/router"
)

func TestProxyBufferPoolResetAndNoHTTPResponseLeakage(t *testing.T) {
	bp := newProxyBufferPool()

	b1 := bp.Get()
	if len(b1) != proxyCopyBufferSize || cap(b1) < proxyCopyBufferSize {
		t.Fatalf("Get() len=%d cap=%d, want %d", len(b1), cap(b1), proxyCopyBufferSize)
	}
	// Simulate caller returning a truncated sub-slice; Get must restore full 32 KiB length.
	bp.Put(b1[:5])
	b2 := bp.Get()
	if len(b2) != proxyCopyBufferSize {
		t.Fatalf("re-acquired Get() len = %d, want %d", len(b2), proxyCopyBufferSize)
	}
	bp.Put(b2)

	// Undersized foreign slice passed to Put must be ignored safely.
	bp.Put(make([]byte, 16))
	b3 := bp.Get()
	if len(b3) != proxyCopyBufferSize {
		t.Fatalf("Get() after undersized Put returned len=%d, want %d", len(b3), proxyCopyBufferSize)
	}
	bp.Put(b3)

	// End-to-end check: large secret response followed by small response never leaks tail bytes.
	var seq atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if seq.Add(1) == 1 {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(strings.Repeat("SECRET-RESPONSE-1-", 200)))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("short-ok"))
	}))
	defer backend.Close()

	snap, err := router.BuildSnapshot(config.RoutesConfig{
		Pools:  []config.PoolConfig{{Name: "p1", Instances: []config.InstanceConfig{{URL: backend.URL}}}},
		Routes: []config.RouteConfig{{ID: "r1", PathPrefix: "/", Pool: "p1"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer snap.CloseAllLimiters()

	p, err := New(2*time.Second, http.DefaultTransport, nil)
	if err != nil {
		t.Fatal(err)
	}
	h := router.New(snap, p)
	// Force single pool slot reuse by running sequentially on the same goroutine.
	for i, want := range []string{strings.Repeat("SECRET-RESPONSE-1-", 200), "short-ok"} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/test", nil)
		h.ServeHTTP(rec, req)
		got, _ := io.ReadAll(rec.Result().Body)
		_ = rec.Result().Body.Close()
		if string(got) != want {
			t.Fatalf("response %d = %q (len %d), want len %d", i+1, string(got), len(got), len(want))
		}
	}
}
