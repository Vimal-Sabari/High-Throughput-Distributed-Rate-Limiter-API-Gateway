package proxy_test

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/breaker"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/proxy"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/upstream"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

type failingStreamBody struct {
	chunk []byte
	read  bool
}

func (f *failingStreamBody) Read(p []byte) (int, error) {
	if !f.read {
		f.read = true
		n := copy(p, f.chunk)
		return n, nil
	}
	return 0, io.ErrUnexpectedEOF
}

func (f *failingStreamBody) Close() error { return nil }

func TestClassifyAttemptTable(t *testing.T) {
	failStatuses := []int{502, 503, 504}
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	dlCtx, dlCancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer dlCancel()

	cases := []struct {
		name string
		ctx  context.Context
		resp *http.Response
		err  error
		want breaker.Outcome
	}{
		{"ok_200", context.Background(), &http.Response{StatusCode: 200}, nil, breaker.OutcomeSuccess},
		{"client_404_is_success", context.Background(), &http.Response{StatusCode: 404}, nil, breaker.OutcomeSuccess},
		{"plain_500_is_success_by_default", context.Background(), &http.Response{StatusCode: 500}, nil, breaker.OutcomeSuccess},
		{"502_is_failure", context.Background(), &http.Response{StatusCode: 502}, nil, breaker.OutcomeFailure},
		{"503_is_failure", context.Background(), &http.Response{StatusCode: 503}, nil, breaker.OutcomeFailure},
		{"504_is_failure", context.Background(), &http.Response{StatusCode: 504}, nil, breaker.OutcomeFailure},
		{"dial_refused_is_failure", context.Background(), nil, &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("refused")}, breaker.OutcomeFailure},
		{"eof_before_headers_is_failure", context.Background(), nil, io.EOF, breaker.OutcomeFailure},
		{"gateway_deadline_before_headers_is_failure", dlCtx, nil, context.DeadlineExceeded, breaker.OutcomeFailure},
		{"gateway_deadline_after_headers_200_is_success", dlCtx, &http.Response{StatusCode: 200}, nil, breaker.OutcomeSuccess},
		{"client_cancel_is_ignore", canceledCtx, nil, context.Canceled, breaker.OutcomeIgnore},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := proxy.ClassifyAttempt(tc.ctx, tc.resp, tc.err, failStatuses); got != tc.want {
				t.Fatalf("ClassifyAttempt = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestBreakerTransportPostHeaderBodyErrorDoesNotFail(t *testing.T) {
	br, err := breaker.New(breaker.Config{
		Enabled:             true,
		Window:              10 * time.Second,
		MinRequests:         2,
		FailureRatio:        0.5,
		OpenTimeout:         5 * time.Second,
		MaxOpenTimeout:      10 * time.Second,
		HalfOpenMaxRequests: 1,
		HalfOpenSuccesses:   1,
		FailureStatuses:     []int{502, 503, 504},
	})
	if err != nil {
		t.Fatalf("breaker.New: %v", err)
	}

	bt := proxy.NewBreakerTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       &failingStreamBody{chunk: []byte("partial")},
			Header:     make(http.Header),
		}, nil
	}))

	inst := upstream.NewInstance(nil)
	inst.Breaker = br

	for i := 0; i < 4; i++ {
		p, ok := br.Allow()
		if !ok {
			t.Fatalf("unexpected open breaker at call %d", i)
		}
		req, _ := http.NewRequest(http.MethodGet, "http://example.com/stream", nil)
		req = req.WithContext(proxy.WithAttempt(req.Context(), &proxy.AttemptState{
			Instance:        inst,
			Permit:          &p,
			FailureStatuses: []int{502, 503, 504},
		}))
		resp, err := bt.RoundTrip(req)
		if err != nil {
			t.Fatalf("RoundTrip: %v", err)
		}
		_, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr == nil || !strings.Contains(readErr.Error(), "unexpected EOF") {
			t.Fatalf("expected body read error, got %v", readErr)
		}
	}

	// Even after 4 streaming body errors, breaker must stay Closed!
	if br.State() != breaker.StateClosed || br.Stats().Trips != 0 {
		t.Fatalf("post-header stream errors tripped breaker: %+v", br.Stats())
	}
}
