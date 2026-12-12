// Command mockbackend provides a controllable HTTP upstream for local testing and benchmarks.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	defaultLoadSize = 256
	maxLoadSize     = 1 << 20 // 1 MiB safety bound for /load responses
)

var constLoadPayload = buildLoadPayload(maxLoadSize)

func buildLoadPayload(n int) []byte {
	const pattern = "0123456789abcdef"
	buf := make([]byte, n)
	for i := 0; i < n; i++ {
		buf[i] = pattern[i%len(pattern)]
	}
	return buf
}

func main() {
	os.Exit(run())
}

func run() int {
	addr := flag.String("addr", ":9000", "listen address for mock backend")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	var healthy atomic.Bool
	healthy.Store(true)
	var mode atomic.Value
	mode.Store("ok")
	var currentConns atomic.Int64
	var maxConns atomic.Int64
	var totalReqs atomic.Uint64

	mux := newHandler(*addr, &healthy, &mode, &currentConns, &maxConns, &totalReqs)

	srv := &http.Server{
		Addr:              *addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		logger.Info("mockbackend starting", slog.String("addr", *addr))
		errCh <- srv.ListenAndServe()
	}()

	select {
	case err := <-errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("mockbackend failed", slog.Any("error", err))
			return 1
		}
		return 0
	case <-ctx.Done():
		logger.Info("mockbackend shutting down")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			_ = srv.Close()
		}
		<-errCh
		return 0
	}
}

func handleLoad(w http.ResponseWriter, r *http.Request) {
	if r.Body != nil && r.Body != http.NoBody && r.ContentLength != 0 {
		_, _ = io.Copy(io.Discard, r.Body)
	}

	var delay time.Duration
	if rawDelay := r.URL.Query().Get("delay"); rawDelay != "" {
		d, err := time.ParseDuration(rawDelay)
		if err != nil || d < 0 {
			w.Header()["Content-Type"] = []string{"application/json; charset=utf-8"}
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"invalid delay duration"}`))
			return
		}
		delay = d
	}

	size := defaultLoadSize
	if rawSize := r.URL.Query().Get("size"); rawSize != "" {
		s, err := strconv.Atoi(rawSize)
		if err != nil || s < 0 || s > maxLoadSize {
			w.Header()["Content-Type"] = []string{"application/json; charset=utf-8"}
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"invalid size parameter; expected 0..1048576"}`))
			return
		}
		size = s
	}

	if delay > 0 {
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-r.Context().Done():
			timer.Stop()
			return
		}
	}

	hdr := w.Header()
	hdr["Content-Type"] = []string{"application/octet-stream"}
	hdr["Content-Length"] = []string{strconv.Itoa(size)}
	w.WriteHeader(http.StatusOK)
	if size > 0 && r.Method != http.MethodHead {
		_, _ = w.Write(constLoadPayload[:size])
	}
}

func newHandler(
	addr string,
	healthy *atomic.Bool,
	mode *atomic.Value,
	currentConns *atomic.Int64,
	maxConns *atomic.Int64,
	totalReqs *atomic.Uint64,
) http.Handler {
	echo := makeEchoHandler(addr)
	wrapMode := func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			totalReqs.Add(1)
			cur := currentConns.Add(1)
			for {
				prev := maxConns.Load()
				if cur <= prev || maxConns.CompareAndSwap(prev, cur) {
					break
				}
			}
			defer currentConns.Add(-1)
			makeModeHandler(mode, next)(w, r)
		}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", makeHealthzHandler(healthy))
	mux.HandleFunc("/admin/health", makeAdminHealthHandler(healthy))
	mux.HandleFunc("/admin/mode", makeAdminModeHandler(mode))
	mux.HandleFunc("/admin/stats", makeAdminStatsHandler(currentConns, maxConns, totalReqs))
	mux.HandleFunc("/load", wrapMode(handleLoad))
	mux.HandleFunc("/load/", wrapMode(handleLoad))
	mux.HandleFunc("/echo", wrapMode(echo))
	mux.HandleFunc("/status", wrapMode(handleStatus))
	mux.HandleFunc("/slow", wrapMode(handleSlow))
	mux.HandleFunc("/busy", wrapMode(handleBusy))
	mux.HandleFunc("/stream", wrapMode(handleStream))
	// Also echo prefixed paths (e.g. /users/echo, /orders/items) when testing routed pools.
	mux.HandleFunc("/", wrapMode(echo))
	return mux
}

func makeHealthzHandler(healthy *atomic.Bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		if !healthy.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"status":"down"}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}
}

func makeAdminHealthHandler(healthy *atomic.Bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			_, _ = w.Write([]byte(`{"error":"method not allowed; use POST"}`))
			return
		}
		switch r.URL.Query().Get("status") {
		case "up":
			healthy.Store(true)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"up"}`))
		case "down":
			healthy.Store(false)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"down"}`))
		default:
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"invalid status; expected up or down"}`))
		}
	}
}

func makeAdminModeHandler(mode *atomic.Value) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			_, _ = w.Write([]byte(`{"error":"method not allowed; use POST"}`))
			return
		}
		m := r.URL.Query().Get("mode")
		switch m {
		case "ok", "500", "503", "reset", "hang":
			mode.Store(m)
			w.WriteHeader(http.StatusOK)
			_, _ = fmt.Fprintf(w, `{"mode":%q}`, m)
		default:
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"invalid mode; expected ok, 500, 503, reset, or hang"}`))
		}
	}
}

func makeModeHandler(mode *atomic.Value, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		m, _ := mode.Load().(string)
		switch m {
		case "500":
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":"injected_500"}`))
			return
		case "503":
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"injected_503"}`))
			return
		case "reset":
			if hj, ok := w.(http.Hijacker); ok {
				if conn, _, err := hj.Hijack(); err == nil {
					_ = conn.Close()
					return
				}
			}
			panic(http.ErrAbortHandler)
		case "hang":
			<-r.Context().Done()
			return
		default:
			next(w, r)
		}
	}
}

func makeEchoHandler(addr string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		n, err := io.Copy(io.Discard, r.Body)
		if err != nil {
			http.Error(w, "failed to read body", http.StatusBadRequest)
			return
		}

		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_ = json.NewEncoder(w).Encode(struct {
			Addr       string              `json:"addr"`
			Method     string              `json:"method"`
			Path       string              `json:"path"`
			Query      string              `json:"query"`
			Headers    map[string][]string `json:"headers"`
			BodyLength int64               `json:"body_length"`
		}{
			Addr:       addr,
			Method:     r.Method,
			Path:       r.URL.Path,
			Query:      r.URL.RawQuery,
			Headers:    r.Header,
			BodyLength: n,
		})
	}
}

func handleStatus(w http.ResponseWriter, r *http.Request) {
	rawCode := r.URL.Query().Get("code")
	code, err := strconv.Atoi(rawCode)
	if err != nil || code < 100 || code > 599 {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"invalid code parameter; expected 100-599"}`))
		return
	}

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_, _ = fmt.Fprintf(w, `{"status":%d}`, code)
}

func handleSlow(w http.ResponseWriter, r *http.Request) {
	delay := 2 * time.Second
	if raw := r.URL.Query().Get("delay"); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < 0 {
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"invalid delay duration"}`))
			return
		}
		delay = d
	}

	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-timer.C:
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintf(w, `{"delayed":%q}`, delay.String())
	case <-r.Context().Done():
		return
	}
}

func makeAdminStatsHandler(cur, peak *atomic.Int64, total *atomic.Uint64) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		if r.Method == http.MethodPost && r.URL.Query().Get("reset") == "1" {
			peak.Store(cur.Load())
			total.Store(0)
		}
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintf(w, `{"current":%d,"max_concurrent":%d,"total":%d}`, cur.Load(), peak.Load(), total.Load())
	}
}

func handleBusy(w http.ResponseWriter, r *http.Request) {
	hold := 100 * time.Millisecond
	for _, param := range []string{"hold", "delay"} {
		if raw := r.URL.Query().Get(param); raw != "" {
			d, err := time.ParseDuration(raw)
			if err != nil || d < 0 {
				w.Header().Set("Content-Type", "application/json; charset=utf-8")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"invalid duration parameter"}`))
				return
			}
			hold = d
			break
		}
	}

	timer := time.NewTimer(hold)
	defer timer.Stop()

	select {
	case <-timer.C:
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintf(w, `{"held":%q}`, hold.String())
	case <-r.Context().Done():
		return
	}
}

func handleStream(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)

	rc := http.NewResponseController(w)
	for i := 1; i <= 5; i++ {
		if _, err := fmt.Fprintf(w, "chunk %d\n", i); err != nil {
			return
		}
		_ = rc.Flush()

		if i == 5 {
			break
		}
		timer := time.NewTimer(150 * time.Millisecond)
		select {
		case <-timer.C:
		case <-r.Context().Done():
			timer.Stop()
			return
		}
	}
}
