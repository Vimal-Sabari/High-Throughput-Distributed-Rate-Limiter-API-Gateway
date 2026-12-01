package upstream

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"sync"
	"time"
)

const (
	defaultMaxStartJitter = 50 * time.Millisecond
	maxProbeBodyBytes     = 4 << 10 // 4 KiB bounded drain for connection reuse
)

// Checker runs bounded, hysteresis-based active health checks for a set of pools.
type Checker struct {
	pools          []*Pool
	logger         *slog.Logger
	maxStartJitter time.Duration
	customClient   *http.Client
	ownTransport   *http.Transport

	mu      sync.Mutex
	started bool
	stopped bool
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

// CheckerOption customizes Checker behavior (primarily for deterministic tests).
type CheckerOption func(*Checker)

// WithMaxStartJitter sets the upper bound on random startup jitter per instance checker.
func WithMaxStartJitter(d time.Duration) CheckerOption {
	return func(c *Checker) {
		if d < 0 {
			d = 0
		}
		c.maxStartJitter = d
	}
}

// WithHTTPClient overrides the HTTP client used to execute health probes.
func WithHTTPClient(client *http.Client) CheckerOption {
	return func(c *Checker) {
		c.customClient = client
	}
}

// NewChecker constructs a Checker for the provided pools.
func NewChecker(pools []*Pool, logger *slog.Logger, opts ...CheckerOption) *Checker {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}

	c := &Checker{
		pools:          pools,
		logger:         logger,
		maxStartJitter: defaultMaxStartJitter,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}

	if c.customClient == nil {
		c.ownTransport = &http.Transport{
			Proxy: http.ProxyFromEnvironment,
			DialContext: (&net.Dialer{
				Timeout:   2 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			MaxIdleConns:        128,
			MaxIdleConnsPerHost: 2,
			IdleConnTimeout:     30 * time.Second,
		}
	}

	return c
}

// Start spawns one goroutine per instance for every pool with health checks enabled.
// Calling Start more than once or after Stop is a safe no-op.
func (c *Checker) Start() {
	c.mu.Lock()
	if c.started || c.stopped {
		c.mu.Unlock()
		return
	}
	c.started = true
	ctx, cancel := context.WithCancel(context.Background())
	c.cancel = cancel
	c.mu.Unlock()

	for _, pool := range c.pools {
		if pool == nil || !pool.HealthCheck.Enabled {
			continue
		}
		client := c.clientForPool(pool.HealthCheck)
		for _, inst := range pool.Instances {
			if inst == nil || inst.URL == nil {
				continue
			}
			c.wg.Add(1)
			go c.runInstance(ctx, pool.Name, inst, pool.HealthCheck, client)
		}
	}
}

// Stop cancels all active probe contexts, waits for every checker goroutine to exit,
// and closes any idle probe connections so no background goroutines remain.
func (c *Checker) Stop() {
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return
	}
	c.stopped = true
	cancel := c.cancel
	c.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	c.wg.Wait()

	if c.ownTransport != nil {
		c.ownTransport.CloseIdleConnections()
	}
}

func (c *Checker) clientForPool(hc HealthCheckConfig) *http.Client {
	if c.customClient != nil {
		return c.customClient
	}
	return &http.Client{
		Transport: c.ownTransport,
		Timeout:   hc.Timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func (c *Checker) runInstance(ctx context.Context, poolName string, inst *Instance, hc HealthCheckConfig, client *http.Client) {
	defer c.wg.Done()

	if jitter := c.computeJitter(hc.Interval); jitter > 0 {
		timer := time.NewTimer(jitter)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}

	probeURL := inst.URL.ResolveReference(&url.URL{Path: hc.Path}).String()

	// These counters are owned exclusively by this goroutine, avoiding any lock contention.
	var consecutiveFailures int
	var consecutiveSuccesses int

	evaluateProbe := func() {
		ok, reason := c.probeOnce(ctx, client, probeURL, hc.Timeout)
		c.logger.DebugContext(
			ctx,
			"health probe completed",
			slog.String("pool", poolName),
			slog.String("instance", inst.URL.String()),
			slog.Bool("ok", ok),
			slog.String("reason", reason),
		)

		if ok {
			consecutiveFailures = 0
			if !inst.IsHealthy() {
				consecutiveSuccesses++
				if consecutiveSuccesses >= hc.HealthyThreshold {
					inst.SetHealthy(true)
					consecutiveSuccesses = 0
					c.logger.InfoContext(
						ctx,
						"instance became healthy",
						slog.String("pool", poolName),
						slog.String("instance", inst.URL.String()),
						slog.String("reason", reason),
					)
				}
			}
			return
		}

		consecutiveSuccesses = 0
		if inst.IsHealthy() {
			consecutiveFailures++
			if consecutiveFailures >= hc.UnhealthyThreshold {
				inst.SetHealthy(false)
				consecutiveFailures = 0
				c.logger.WarnContext(
					ctx,
					"instance became unhealthy",
					slog.String("pool", poolName),
					slog.String("instance", inst.URL.String()),
					slog.String("reason", reason),
				)
			}
		}
	}

	// Fire the first probe immediately after start jitter.
	evaluateProbe()

	ticker := time.NewTicker(hc.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			evaluateProbe()
		}
	}
}

func (c *Checker) computeJitter(interval time.Duration) time.Duration {
	if c.maxStartJitter <= 0 {
		return 0
	}
	limit := c.maxStartJitter
	if half := interval / 2; half < limit {
		limit = half
	}
	if limit <= 0 {
		return 0
	}
	return time.Duration(rand.Int64N(int64(limit)))
}

func (c *Checker) probeOnce(parentCtx context.Context, client *http.Client, probeURL string, timeout time.Duration) (bool, string) {
	probeCtx, cancel := context.WithTimeout(parentCtx, timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, probeURL, nil)
	if err != nil {
		return false, fmt.Sprintf("build request: %v", err)
	}

	resp, err := client.Do(req)
	if err != nil {
		return false, err.Error()
	}
	_, _ = io.CopyN(io.Discard, resp.Body, maxProbeBodyBytes)
	_ = resp.Body.Close()

	if resp.StatusCode >= 200 && resp.StatusCode <= 299 {
		return true, fmt.Sprintf("status_%d", resp.StatusCode)
	}
	return false, fmt.Sprintf("status_%d", resp.StatusCode)
}
