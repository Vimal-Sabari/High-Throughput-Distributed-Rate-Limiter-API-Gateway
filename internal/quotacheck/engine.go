package quotacheck

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// AlgoTokenBucket selects token-bucket bound calculations.
	AlgoTokenBucket = "tb"
	// AlgoSlidingWindow selects sliding-window-log bound calculations.
	AlgoSlidingWindow = "swl"
)

// Config parameterizes a closed-loop multi-replica quota verification run.
type Config struct {
	Targets     []string
	Path        string
	APIKey      string
	Algo        string
	Burst       int
	Rate        int
	Per         time.Duration
	Limit       int
	Window      time.Duration
	Duration    time.Duration
	Concurrency int
	AllowOther  bool
	MinRatio    float64
	RandomPick  bool
	HTTPClient  *http.Client
}

// ReplicaCounts breaks down request outcomes for a single target replica base URL.
type ReplicaCounts struct {
	Target   string `json:"target"`
	Admitted int    `json:"admitted"`
	Denied   int    `json:"denied"`
	Other    int    `json:"other"`
}

// EnvironmentInfo records the host runtime characteristics of the measurement run.
type EnvironmentInfo struct {
	GoVersion string `json:"go_version"`
	GOOS      string `json:"goos"`
	GOARCH    string `json:"goarch"`
	NumCPU    int    `json:"num_cpu"`
}

// Report is the JSON-serializable output of a quotacheck run.
type Report struct {
	Targets      []string        `json:"targets"`
	Algo         string          `json:"algo"`
	Burst        int             `json:"burst,omitempty"`
	Rate         int             `json:"rate,omitempty"`
	Per          string          `json:"per,omitempty"`
	Limit        int             `json:"limit,omitempty"`
	Window       string          `json:"window,omitempty"`
	Duration     string          `json:"duration"`
	Concurrency  int             `json:"concurrency"`
	Offered      int             `json:"offered"`
	Admitted     int             `json:"admitted"`
	Denied       int             `json:"denied"`
	Other        int             `json:"other"`
	PerReplica   []ReplicaCounts `json:"per_replica"`
	StatusCounts map[int]int     `json:"status_counts,omitempty"`
	Span         string          `json:"span"`
	SpanMs       float64         `json:"span_ms"`
	Bound        int             `json:"bound"`
	MinExpected  int             `json:"min_expected"`
	Verdict      string          `json:"verdict"`
	Reasons      []string        `json:"reasons,omitempty"`
	Environment  EnvironmentInfo `json:"environment"`
}

// Validate checks cfg and returns an aggregated validation error if invalid.
func Validate(cfg Config) error {
	var errs []error
	if len(cfg.Targets) == 0 {
		errs = append(errs, errors.New("at least one target URL is required"))
	}
	for i, tgt := range cfg.Targets {
		if strings.TrimSpace(tgt) == "" {
			errs = append(errs, fmt.Errorf("target[%d] must be non-empty", i))
		}
	}
	if cfg.Duration <= 0 {
		errs = append(errs, fmt.Errorf("duration must be > 0, got %s", cfg.Duration))
	}
	if cfg.Concurrency < 1 {
		errs = append(errs, fmt.Errorf("concurrency must be >= 1, got %d", cfg.Concurrency))
	}
	switch cfg.Algo {
	case AlgoTokenBucket:
		if cfg.Burst < 1 {
			errs = append(errs, fmt.Errorf("burst must be >= 1, got %d", cfg.Burst))
		}
		if cfg.Rate < 1 {
			errs = append(errs, fmt.Errorf("rate must be >= 1, got %d", cfg.Rate))
		}
		if cfg.Per <= 0 {
			errs = append(errs, fmt.Errorf("per must be > 0, got %s", cfg.Per))
		}
	case AlgoSlidingWindow:
		if cfg.Limit < 1 {
			errs = append(errs, fmt.Errorf("limit must be >= 1, got %d", cfg.Limit))
		}
		if cfg.Window <= 0 {
			errs = append(errs, fmt.Errorf("window must be > 0, got %s", cfg.Window))
		}
	default:
		errs = append(errs, fmt.Errorf("algo %q must be %q or %q", cfg.Algo, AlgoTokenBucket, AlgoSlidingWindow))
	}
	return errors.Join(errs...)
}

// Run executes closed-loop workers against cfg.Targets for cfg.Duration, computes analytic
// quota bounds over the observed monotonic [firstSend, lastResp] span, and returns a Report.
func Run(ctx context.Context, cfg Config) (Report, error) {
	if err := Validate(cfg); err != nil {
		return Report{}, fmt.Errorf("quotacheck: invalid config: %w", err)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	path := cfg.Path
	if path == "" {
		path = "/"
	} else if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}

	urls := make([]string, len(cfg.Targets))
	for i, tgt := range cfg.Targets {
		urls[i] = strings.TrimRight(tgt, "/") + path
	}

	client := cfg.HTTPClient
	var ownedTransport *http.Transport
	if client == nil {
		perHost := cfg.Concurrency
		if perHost < 16 {
			perHost = 16
		}
		ownedTransport = &http.Transport{
			MaxIdleConns:        perHost * len(urls),
			MaxIdleConnsPerHost: perHost,
			MaxConnsPerHost:     perHost,
			IdleConnTimeout:     30 * time.Second,
		}
		client = &http.Client{
			Transport: ownedTransport,
			Timeout:   5 * time.Second,
		}
	}
	defer func() {
		if ownedTransport != nil {
			ownedTransport.CloseIdleConnections()
		}
	}()

	type replicaCounters struct {
		admitted atomic.Int64
		denied   atomic.Int64
		other    atomic.Int64
		mu       sync.Mutex
		statuses map[int]int
	}
	perRep := make([]replicaCounters, len(urls))
	for i := range perRep {
		perRep[i].statuses = make(map[int]int)
	}

	var minSendNs atomic.Int64
	minSendNs.Store(-1)
	var maxRespNs atomic.Int64

	var rrSeq atomic.Uint64
	runStart := time.Now()
	runCtx, cancel := context.WithTimeout(ctx, cfg.Duration)
	defer cancel()

	var wg sync.WaitGroup
	for w := 0; w < cfg.Concurrency; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(workerID+1), uint64(runStart.UnixNano())))

			for {
				if runCtx.Err() != nil {
					return
				}

				var idx int
				if cfg.RandomPick {
					idx = rng.IntN(len(urls))
				} else {
					idx = int((rrSeq.Add(1) - 1) % uint64(len(urls)))
				}

				req, err := http.NewRequestWithContext(runCtx, http.MethodGet, urls[idx], nil)
				if err != nil {
					perRep[idx].other.Add(1)
					continue
				}
				if cfg.APIKey != "" {
					req.Header.Set("X-API-Key", cfg.APIKey)
				}

				sendOff := int64(time.Since(runStart))
				updateMinAtomic(&minSendNs, sendOff)

				resp, err := client.Do(req)
				respOff := int64(time.Since(runStart))
				updateMaxAtomic(&maxRespNs, respOff)

				if err != nil {
					// If our closed-loop timer cancelled an in-flight request cleanly, stop without
					// recording a spurious error response.
					if runCtx.Err() != nil {
						return
					}
					perRep[idx].other.Add(1)
					perRep[idx].mu.Lock()
					perRep[idx].statuses[0]++
					perRep[idx].mu.Unlock()
					continue
				}

				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()

				perRep[idx].mu.Lock()
				perRep[idx].statuses[resp.StatusCode]++
				perRep[idx].mu.Unlock()

				switch resp.StatusCode {
				case http.StatusOK:
					perRep[idx].admitted.Add(1)
				case http.StatusTooManyRequests:
					perRep[idx].denied.Add(1)
				default:
					perRep[idx].other.Add(1)
				}
			}
		}(w)
	}
	wg.Wait()

	var span time.Duration
	if first := minSendNs.Load(); first >= 0 {
		if last := maxRespNs.Load(); last >= first {
			span = time.Duration(last - first)
		}
	}

	report := Report{
		Targets:      append([]string(nil), cfg.Targets...),
		Algo:         cfg.Algo,
		Duration:     cfg.Duration.String(),
		Concurrency:  cfg.Concurrency,
		PerReplica:   make([]ReplicaCounts, len(urls)),
		StatusCounts: make(map[int]int),
		Span:         span.String(),
		SpanMs:       float64(span) / float64(time.Millisecond),
		Environment: EnvironmentInfo{
			GoVersion: runtime.Version(),
			GOOS:      runtime.GOOS,
			GOARCH:    runtime.GOARCH,
			NumCPU:    runtime.NumCPU(),
		},
	}

	for i, tgt := range cfg.Targets {
		rc := ReplicaCounts{
			Target:   tgt,
			Admitted: int(perRep[i].admitted.Load()),
			Denied:   int(perRep[i].denied.Load()),
			Other:    int(perRep[i].other.Load()),
		}
		report.PerReplica[i] = rc
		report.Admitted += rc.Admitted
		report.Denied += rc.Denied
		report.Other += rc.Other
		perRep[i].mu.Lock()
		for code, cnt := range perRep[i].statuses {
			report.StatusCounts[code] += cnt
		}
		perRep[i].mu.Unlock()
	}
	report.Offered = report.Admitted + report.Denied + report.Other

	ratio := cfg.MinRatio
	if ratio == 0 {
		ratio = DefaultMinAdmitRatio
	} else if ratio < 0 {
		ratio = 0
	}

	var initialCap int
	switch cfg.Algo {
	case AlgoTokenBucket:
		report.Burst = cfg.Burst
		report.Rate = cfg.Rate
		report.Per = cfg.Per.String()
		report.Bound = TokenBucketBound(cfg.Burst, cfg.Rate, cfg.Per, span)
		report.MinExpected = TokenBucketMinExpected(cfg.Burst, cfg.Rate, cfg.Per, span, ratio)
		initialCap = cfg.Burst
	case AlgoSlidingWindow:
		report.Limit = cfg.Limit
		report.Window = cfg.Window.String()
		report.Bound = SlidingWindowBound(cfg.Limit, cfg.Window, span)
		report.MinExpected = SlidingWindowMinExpected(cfg.Limit, cfg.Window, span, ratio)
		initialCap = cfg.Limit
	}

	var reasons []string
	if report.Offered == 0 {
		reasons = append(reasons, "no completed requests during run")
	}
	if report.Other > 0 && !cfg.AllowOther {
		reasons = append(reasons, fmt.Sprintf("observed %d unexpected non-200/429 responses (set AllowOther to ignore)", report.Other))
	}
	if report.Admitted > report.Bound {
		reasons = append(reasons, fmt.Sprintf("admitted (%d) exceeded upper bound (%d) over span %s", report.Admitted, report.Bound, span))
	}
	if report.Offered >= initialCap {
		if report.Admitted < initialCap {
			reasons = append(reasons, fmt.Sprintf("admitted (%d) below initial capacity (%d) despite %d offered requests", report.Admitted, initialCap, report.Offered))
		} else if report.Admitted < report.MinExpected {
			reasons = append(reasons, fmt.Sprintf("admitted (%d) below liveness floor (%d) over span %s", report.Admitted, report.MinExpected, span))
		}
	}

	if len(reasons) == 0 {
		report.Verdict = "PASS"
	} else {
		report.Verdict = "FAIL"
		report.Reasons = reasons
	}
	return report, nil
}

func updateMinAtomic(dst *atomic.Int64, v int64) {
	for {
		cur := dst.Load()
		if cur >= 0 && cur <= v {
			return
		}
		if dst.CompareAndSwap(cur, v) {
			return
		}
	}
}

func updateMaxAtomic(dst *atomic.Int64, v int64) {
	for {
		cur := dst.Load()
		if cur >= v {
			return
		}
		if dst.CompareAndSwap(cur, v) {
			return
		}
	}
}
