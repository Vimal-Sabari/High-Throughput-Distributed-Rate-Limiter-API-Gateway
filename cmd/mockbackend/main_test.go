package main

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func newTestServer() *httptest.Server {
	var healthy atomic.Bool
	healthy.Store(true)
	var mode atomic.Value
	mode.Store("ok")
	var cur, peak atomic.Int64
	var total atomic.Uint64
	return httptest.NewServer(newHandler(":0", &healthy, &mode, &cur, &peak, &total))
}

func TestLoadEndpointSizeDelayKeepAliveAndConcurrency(t *testing.T) {
	srv := newTestServer()
	defer srv.Close()

	// Dedicated client reusing keep-alive connections across concurrent callers.
	tr := &http.Transport{
		MaxIdleConns:        32,
		MaxIdleConnsPerHost: 32,
		DisableKeepAlives:   false,
	}
	defer tr.CloseIdleConnections()
	client := &http.Client{Transport: tr, Timeout: 5 * time.Second}

	// Default size (256), explicit sizes (0 and 4096), and sub-route /load/swl.
	for _, tc := range []struct {
		path string
		want int
	}{
		{"/load", defaultLoadSize},
		{"/load?size=0", 0},
		{"/load?size=4096", 4096},
		{"/load/swl?size=512", 512},
	} {
		resp, err := client.Get(srv.URL + tc.path)
		if err != nil {
			t.Fatalf("GET %s error: %v", tc.path, err)
		}
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			t.Fatalf("read %s error: %v", tc.path, err)
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status=%d, want 200", tc.path, resp.StatusCode)
		}
		if len(body) != tc.want {
			t.Fatalf("GET %s body len=%d, want %d", tc.path, len(body), tc.want)
		}
		if !bytes.Equal(body, constLoadPayload[:tc.want]) {
			t.Fatalf("GET %s payload mismatch", tc.path)
		}
		if resp.Close {
			t.Fatalf("GET %s closed connection; expected keep-alive", tc.path)
		}
	}

	// Delay check (25ms).
	start := time.Now()
	resp, err := client.Get(srv.URL + "/load?delay=25ms&size=64")
	if err != nil {
		t.Fatalf("delayed GET error: %v", err)
	}
	_, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if elapsed := time.Since(start); elapsed < 15*time.Millisecond {
		t.Fatalf("delayed GET completed too fast: %s", elapsed)
	}

	// Invalid query parameters return 400.
	for _, bad := range []string{"/load?delay=notadur", "/load?delay=-1s", "/load?size=-1", "/load?size=9999999"} {
		badResp, err := client.Get(srv.URL + bad)
		if err != nil {
			t.Fatalf("GET %s error: %v", bad, err)
		}
		_ = badResp.Body.Close()
		if badResp.StatusCode != http.StatusBadRequest {
			t.Fatalf("GET %s status=%d, want 400", bad, badResp.StatusCode)
		}
	}

	// Concurrent keep-alive safety under -race.
	var wg sync.WaitGroup
	errs := make(chan error, 32*20)
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				reqSize := (id*20+i)%256 + 1
				r, err := client.Get(fmt.Sprintf("%s/load?delay=0s&size=%d", srv.URL, reqSize))
				if err != nil {
					errs <- err
					return
				}
				b, err := io.ReadAll(r.Body)
				_ = r.Body.Close()
				if err != nil || r.StatusCode != http.StatusOK || len(b) != reqSize {
					errs <- fmt.Errorf("unexpected response status=%d len=%d want=%d err=%v", r.StatusCode, len(b), reqSize, err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}
