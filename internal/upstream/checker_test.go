package upstream_test

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/logging"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/upstream"
)

type syncLogBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *syncLogBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

func (s *syncLogBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.String()
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out after %v: %s", timeout, msg)
}

func TestCheckerHysteresisAndRecovery(t *testing.T) {
	var code atomic.Int32
	code.Store(http.StatusOK)

	var probes atomic.Int64
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		probes.Add(1)
		w.WriteHeader(int(code.Load()))
		_, _ = w.Write([]byte("status"))
	}))
	defer backend.Close()

	hc := upstream.HealthCheckConfig{
		Enabled:            true,
		Path:               "/healthz",
		Interval:           25 * time.Millisecond,
		Timeout:            100 * time.Millisecond,
		UnhealthyThreshold: 3,
		HealthyThreshold:   2,
	}
	pool, err := upstream.NewPool("svc", []string{backend.URL}, hc)
	if err != nil {
		t.Fatalf("NewPool error: %v", err)
	}

	var logBuf syncLogBuf
	logger, _ := logging.New(config.LogConfig{Level: "info", Format: "json"}, &logBuf)

	checker := upstream.NewChecker([]*upstream.Pool{pool}, logger, upstream.WithMaxStartJitter(0))
	checker.Start()
	defer checker.Stop()

	inst := pool.Instances[0]

	// Wait for at least 1 healthy probe first.
	waitUntil(t, 1*time.Second, func() bool { return probes.Load() >= 1 }, "initial probe")
	if !inst.IsHealthy() {
		t.Fatal("expected instance to stay healthy")
	}

	// Single flaky failure must NOT mark unhealthy when threshold is 3.
	beforeFail := probes.Load()
	code.Store(http.StatusServiceUnavailable)
	waitUntil(t, 1*time.Second, func() bool { return probes.Load() >= beforeFail+1 }, "one failed probe")
	code.Store(http.StatusOK)
	time.Sleep(60 * time.Millisecond)
	if !inst.IsHealthy() {
		t.Fatal("single flaky failure flipped instance unhealthy")
	}

	// Sustained 503s flip instance unhealthy after 3 failures.
	code.Store(http.StatusServiceUnavailable)
	waitUntil(t, 2*time.Second, func() bool { return !inst.IsHealthy() }, "instance becomes unhealthy")

	// Return 200 -> requires 2 consecutive successes to recover.
	code.Store(http.StatusOK)
	waitUntil(t, 2*time.Second, func() bool { return inst.IsHealthy() }, "instance recovers")

	logs := logBuf.String()
	if !strings.Contains(logs, "instance became unhealthy") || !strings.Contains(logs, "instance became healthy") {
		t.Fatalf("expected transition logs, got:\n%s", logs)
	}
	if strings.Contains(logs, "health probe completed") {
		t.Fatalf("individual probes should not be logged at info level:\n%s", logs)
	}
}

func TestCheckerTimeoutRedirectAndDisabled(t *testing.T) {
	t.Run("timeout and non-2xx redirect count as failures", func(t *testing.T) {
		var mode atomic.Int32 // 0=redirect (302), 1=timeout
		backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if mode.Load() == 0 {
				w.Header().Set("Location", "/other")
				w.WriteHeader(http.StatusFound)
				return
			}
			select {
			case <-time.After(200 * time.Millisecond):
			case <-r.Context().Done():
			}
		}))
		defer backend.Close()

		hc := upstream.HealthCheckConfig{
			Enabled:            true,
			Path:               "/healthz",
			Interval:           20 * time.Millisecond,
			Timeout:            30 * time.Millisecond,
			UnhealthyThreshold: 2,
			HealthyThreshold:   1,
		}
		pool, _ := upstream.NewPool("svc", []string{backend.URL}, hc)
		checker := upstream.NewChecker([]*upstream.Pool{pool}, nil, upstream.WithMaxStartJitter(0))
		checker.Start()
		defer checker.Stop()

		// 302 redirect is not followed and counts as non-2xx failure.
		waitUntil(t, 1*time.Second, func() bool { return !pool.Instances[0].IsHealthy() }, "302 redirect marks unhealthy")

		// Reset to healthy and verify timeout also marks unhealthy.
		pool.Instances[0].SetHealthy(true)
		mode.Store(1)
		waitUntil(t, 1*time.Second, func() bool { return !pool.Instances[0].IsHealthy() }, "timeout marks unhealthy")
	})

	t.Run("disabled health checks send no probes and keep instance healthy", func(t *testing.T) {
		var probes atomic.Int64
		backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			probes.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		defer backend.Close()

		hc := upstream.DefaultHealthCheckConfig()
		hc.Enabled = false
		hc.Interval = 15 * time.Millisecond

		pool, _ := upstream.NewPool("svc", []string{backend.URL}, hc)
		checker := upstream.NewChecker([]*upstream.Pool{pool}, nil, upstream.WithMaxStartJitter(0))
		checker.Start()
		time.Sleep(60 * time.Millisecond)
		checker.Stop()

		if probes.Load() != 0 {
			t.Fatalf("expected 0 probes when disabled, got %d", probes.Load())
		}
		if !pool.Instances[0].IsHealthy() {
			t.Fatal("expected disabled pool instance to remain healthy")
		}
	})
}

func TestCheckerStopNoGoroutineLeak(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer backend.Close()

	// Warm up runtime before capturing baseline goroutine count.
	runtime.GC()
	time.Sleep(20 * time.Millisecond)
	baseline := runtime.NumGoroutine()

	hc := upstream.HealthCheckConfig{
		Enabled:            true,
		Path:               "/healthz",
		Interval:           20 * time.Millisecond,
		Timeout:            50 * time.Millisecond,
		UnhealthyThreshold: 2,
		HealthyThreshold:   2,
	}
	backend2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer backend2.Close()

	pool, err := upstream.NewPool("svc", []string{backend.URL, backend2.URL}, hc)
	if err != nil {
		t.Fatalf("NewPool error: %v", err)
	}

	checker := upstream.NewChecker([]*upstream.Pool{pool}, nil, upstream.WithMaxStartJitter(0))
	checker.Start()
	time.Sleep(50 * time.Millisecond)
	checker.Stop()

	waitUntil(t, 2*time.Second, func() bool {
		return runtime.NumGoroutine() <= baseline+1
	}, "goroutine count did not return to baseline after Stop()")
}
