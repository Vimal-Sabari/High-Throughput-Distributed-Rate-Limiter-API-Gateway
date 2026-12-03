package middleware_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/logging"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/middleware"
)

func TestRecover(t *testing.T) {
	t.Run("recovers panic before write and returns 500", func(t *testing.T) {
		var logBuf bytes.Buffer
		logger, err := logging.New(config.LogConfig{Level: "error", Format: "json"}, &logBuf)
		if err != nil {
			t.Fatalf("logging.New() error: %v", err)
		}

		handler := middleware.Recover(logger)(middleware.RequestID()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			panic("boom")
		})))

		req := httptest.NewRequest(http.MethodGet, "/panic", nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("status = %d, want %d", rec.Code, http.StatusInternalServerError)
		}
		var body map[string]string
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("response is not valid JSON: %v", err)
		}
		if body["error"] != "internal server error" {
			t.Fatalf("body error = %q, want %q", body["error"], "internal server error")
		}
		if body["request_id"] == "" {
			t.Fatal("expected request_id in 500 response body")
		}
		if !strings.Contains(logBuf.String(), "boom") {
			t.Fatalf("expected panic value in logs, got %q", logBuf.String())
		}
	})

	t.Run("does not write 500 when headers or body already written", func(t *testing.T) {
		var logBuf bytes.Buffer
		logger, err := logging.New(config.LogConfig{Level: "error", Format: "json"}, &logBuf)
		if err != nil {
			t.Fatalf("logging.New() error: %v", err)
		}

		handler := middleware.Recover(logger)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("partial"))
			panic("late-boom")
		}))

		req := httptest.NewRequest(http.MethodGet, "/late", nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
		}
		if rec.Body.String() != "partial" {
			t.Fatalf("body = %q, want %q", rec.Body.String(), "partial")
		}
	})

	t.Run("re-panics http.ErrAbortHandler unchanged", func(t *testing.T) {
		var logBuf bytes.Buffer
		logger, err := logging.New(config.LogConfig{Level: "error", Format: "json"}, &logBuf)
		if err != nil {
			t.Fatalf("logging.New() error: %v", err)
		}

		handler := middleware.Recover(logger)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			panic(http.ErrAbortHandler)
		}))

		defer func() {
			rec := recover()
			if rec != http.ErrAbortHandler {
				t.Fatalf("recovered = %v, want http.ErrAbortHandler", rec)
			}
		}()

		req := httptest.NewRequest(http.MethodGet, "/abort", nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
	})
}

func TestRequestID(t *testing.T) {
	tests := []struct {
		name            string
		inbound         string
		expectPreserved bool
	}{
		{
			name:            "generates id when absent",
			inbound:         "",
			expectPreserved: false,
		},
		{
			name:            "preserves valid inbound id",
			inbound:         "req-123_abc.XYZ",
			expectPreserved: true,
		},
		{
			name:            "preserves max length 128 id",
			inbound:         strings.Repeat("a", 128),
			expectPreserved: true,
		},
		{
			name:            "replaces too-long id",
			inbound:         strings.Repeat("a", 129),
			expectPreserved: false,
		},
		{
			name:            "replaces invalid characters",
			inbound:         "bad id with spaces!",
			expectPreserved: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var ctxID string
			var outboundHeader string

			handler := middleware.RequestID()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				ctxID = middleware.RequestIDFromContext(r.Context())
				outboundHeader = r.Header.Get(middleware.RequestIDHeader)
				w.WriteHeader(http.StatusOK)
			}))

			req := httptest.NewRequest(http.MethodGet, "/", nil)
			if tc.inbound != "" {
				req.Header.Set(middleware.RequestIDHeader, tc.inbound)
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			respID := rec.Header().Get(middleware.RequestIDHeader)
			if respID == "" {
				t.Fatal("expected non-empty X-Request-ID response header")
			}
			if ctxID != respID || outboundHeader != respID {
				t.Fatalf("mismatch across response (%q), context (%q), outbound (%q)", respID, ctxID, outboundHeader)
			}
			if tc.expectPreserved {
				if respID != tc.inbound {
					t.Fatalf("id = %q, want preserved %q", respID, tc.inbound)
				}
			} else {
				if respID == tc.inbound || len(respID) != 32 {
					t.Fatalf("expected generated 32-char hex id replacing %q, got %q", tc.inbound, respID)
				}
			}
		})
	}
}

func TestRequestIDConcurrentUniqueness(t *testing.T) {
	const workers = 64
	const perWorker = 1000

	h := middleware.RequestID()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	idsCh := make(chan string, workers*perWorker)
	done := make(chan struct{})
	for g := 0; g < workers; g++ {
		go func() {
			for i := 0; i < perWorker; i++ {
				rec := httptest.NewRecorder()
				req := httptest.NewRequest(http.MethodGet, "/", nil)
				h.ServeHTTP(rec, req)
				idsCh <- rec.Header().Get(middleware.RequestIDHeader)
			}
			done <- struct{}{}
		}()
	}
	for g := 0; g < workers; g++ {
		<-done
	}
	close(idsCh)

	seen := make(map[string]struct{}, workers*perWorker)
	for id := range idsCh {
		if len(id) != 32 {
			t.Fatalf("generated id len = %d (%q), want 32", len(id), id)
		}
		for i := 0; i < len(id); i++ {
			c := id[i]
			if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
				t.Fatalf("generated id %q contains non-hex char %q", id, c)
			}
		}
		if _, dup := seen[id]; dup {
			t.Fatalf("duplicate generated request ID %q", id)
		}
		seen[id] = struct{}{}
	}
	if len(seen) != workers*perWorker {
		t.Fatalf("unique IDs = %d, want %d", len(seen), workers*perWorker)
	}
}

func TestAccessLogAndFlusher(t *testing.T) {
	var logBuf bytes.Buffer
	logger, err := logging.New(config.LogConfig{Level: "info", Format: "json"}, &logBuf)
	if err != nil {
		t.Fatalf("logging.New() error: %v", err)
	}

	var flusherOK bool
	var controllerFlushErr error

	handler := middleware.Recover(logger)(middleware.RequestID()(middleware.AccessLog(logger)(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			f, ok := w.(http.Flusher)
			flusherOK = ok
			if ok {
				f.Flush()
			}
			controllerFlushErr = http.NewResponseController(w).Flush()
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte("hello"))
		}),
	)))

	req := httptest.NewRequest(http.MethodPost, "/echo?secret=topsecret123", nil)
	req.RemoteAddr = "192.0.2.10:54321"
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if !flusherOK {
		t.Fatal("expected ResponseWriter wrapper to implement http.Flusher")
	}
	if controllerFlushErr != nil {
		t.Fatalf("ResponseController.Flush() failed: %v", controllerFlushErr)
	}
	if !rec.Flushed {
		t.Fatal("expected underlying ResponseRecorder to be flushed")
	}

	rawLog := logBuf.String()
	if strings.Contains(rawLog, "secret=topsecret123") || strings.Contains(rawLog, "topsecret123") {
		t.Fatalf("access log leaked query string: %s", rawLog)
	}

	var entry map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(logBuf.Bytes()), &entry); err != nil {
		t.Fatalf("access log is not valid JSON: %v\nraw: %s", err, rawLog)
	}
	if entry["method"] != "POST" {
		t.Errorf("method = %v, want POST", entry["method"])
	}
	if entry["path"] != "/echo" {
		t.Errorf("path = %v, want /echo", entry["path"])
	}
	if entry["status"] != float64(http.StatusCreated) {
		t.Errorf("status = %v, want %d", entry["status"], http.StatusCreated)
	}
	if entry["bytes"] != float64(5) {
		t.Errorf("bytes = %v, want 5", entry["bytes"])
	}
	if entry["remote_addr"] != "192.0.2.10:54321" {
		t.Errorf("remote_addr = %v, want 192.0.2.10:54321", entry["remote_addr"])
	}
	if entry["request_id"] == "" || entry["request_id"] == nil {
		t.Errorf("expected non-empty request_id in log entry: %v", entry)
	}
}
