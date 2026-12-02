package main

import (
	"net/http"
	"net/http/httptest"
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
