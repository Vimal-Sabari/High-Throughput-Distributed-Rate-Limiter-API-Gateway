package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
)

func TestMockBackendAdminModes(t *testing.T) {
	var healthy atomic.Bool
	healthy.Store(true)
	var mode atomic.Value
	mode.Store("ok")

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", makeHealthzHandler(&healthy))
	mux.HandleFunc("/admin/health", makeAdminHealthHandler(&healthy))
	mux.HandleFunc("/admin/mode", makeAdminModeHandler(&mode))
	mux.HandleFunc("/", makeModeHandler(&mode, makeEchoHandler(":0")))

	srv := httptest.NewServer(mux)
	defer srv.Close()

	checkStatus := func(method, path string, want int) {
		t.Helper()
		req, _ := http.NewRequest(method, srv.URL+path, nil)
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatalf("%s %s err: %v", method, path, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != want {
			t.Fatalf("%s %s status = %d, want %d", method, path, resp.StatusCode, want)
		}
	}

	checkStatus(http.MethodGet, "/echo", http.StatusOK)
	checkStatus(http.MethodPost, "/admin/mode?mode=503", http.StatusOK)
	checkStatus(http.MethodGet, "/echo", http.StatusServiceUnavailable)
	// /healthz stays independent and reports 200!
	checkStatus(http.MethodGet, "/healthz", http.StatusOK)

	checkStatus(http.MethodPost, "/admin/mode?mode=500", http.StatusOK)
	checkStatus(http.MethodGet, "/echo", http.StatusInternalServerError)

	checkStatus(http.MethodPost, "/admin/mode?mode=reset", http.StatusOK)
	if _, err := srv.Client().Get(srv.URL + "/echo"); err == nil {
		t.Fatal("expected reset mode to close TCP connection with error")
	}

	checkStatus(http.MethodPost, "/admin/mode?mode=ok", http.StatusOK)
	checkStatus(http.MethodGet, "/echo", http.StatusOK)
}

func TestMockBackendBusyAndAdminStats(t *testing.T) {
	var cur, peak atomic.Int64
	var total atomic.Uint64
	mux := http.NewServeMux()
	mux.HandleFunc("/admin/stats", makeAdminStatsHandler(&cur, &peak, &total))
	mux.HandleFunc("/busy", func(w http.ResponseWriter, r *http.Request) {
		total.Add(1)
		n := cur.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		defer cur.Add(-1)
		handleBusy(w, r)
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := srv.Client().Get(srv.URL + "/busy?hold=40ms")
			if err == nil {
				resp.Body.Close()
			}
		}()
	}
	wg.Wait()

	resp, err := srv.Client().Get(srv.URL + "/admin/stats")
	if err != nil {
		t.Fatalf("GET /admin/stats failed: %v", err)
	}
	defer resp.Body.Close()
	var st struct {
		Current       int64  `json:"current"`
		MaxConcurrent int64  `json:"max_concurrent"`
		Total         uint64 `json:"total"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		t.Fatalf("Decode stats error: %v", err)
	}
	if st.Current != 0 || st.MaxConcurrent < 1 || st.Total != 4 {
		t.Fatalf("unexpected mockbackend stats: %+v", st)
	}
}
