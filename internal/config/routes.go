package config

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/breaker"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/overload"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/upstream"
)

var policyIDRegexp = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)

// InstanceConfig describes a single upstream backend instance in the routes file.
type InstanceConfig struct {
	URL string `json:"url"`
}

// HealthCheckConfig describes optional active health-check settings for a pool.
// Pointer fields distinguish omitted keys (which receive defaults) from explicit zero values.
type HealthCheckConfig struct {
	Enabled            *bool   `json:"enabled,omitempty"`
	Path               *string `json:"path,omitempty"`
	Interval           *string `json:"interval,omitempty"`
	Timeout            *string `json:"timeout,omitempty"`
	UnhealthyThreshold *int    `json:"unhealthy_threshold,omitempty"`
	HealthyThreshold   *int    `json:"healthy_threshold,omitempty"`
}

// CircuitBreakerConfig describes optional per-pool circuit breaker settings in the routes file.
type CircuitBreakerConfig struct {
	Enabled             *bool    `json:"enabled,omitempty"`
	Window              *string  `json:"window,omitempty"`
	MinRequests         *int     `json:"min_requests,omitempty"`
	FailureRatio        *float64 `json:"failure_ratio,omitempty"`
	OpenTimeout         *string  `json:"open_timeout,omitempty"`
	MaxOpenTimeout      *string  `json:"max_open_timeout,omitempty"`
	HalfOpenMaxRequests *int     `json:"half_open_max_requests,omitempty"`
	HalfOpenSuccesses   *int     `json:"half_open_successes,omitempty"`
	FailureStatuses     []int    `json:"failure_statuses,omitempty"`
}

// RetryConfig describes optional per-pool retry and budget settings in the routes file.
type RetryConfig struct {
	Enabled            *bool    `json:"enabled,omitempty"`
	MaxAttempts        *int     `json:"max_attempts,omitempty"`
	BackoffBase        *string  `json:"backoff_base,omitempty"`
	BackoffMax         *string  `json:"backoff_max,omitempty"`
	BudgetRatio        *float64 `json:"budget_ratio,omitempty"`
	BudgetMinPerSecond *int     `json:"budget_min_per_second,omitempty"`
	Methods            []string `json:"methods,omitempty"`
	Statuses           []int    `json:"statuses,omitempty"`
	MaxRetryBodyBytes  *int64   `json:"max_retry_body_bytes,omitempty"`
}

// PoolConfig describes a named pool of backend instances.
type PoolConfig struct {
	Name           string                `json:"name"`
	Instances      []InstanceConfig      `json:"instances"`
	HealthCheck    *HealthCheckConfig    `json:"health_check,omitempty"`
	CircuitBreaker *CircuitBreakerConfig `json:"circuit_breaker,omitempty"`
	Retry          *RetryConfig          `json:"retry,omitempty"`
	HeaderTimeout  *string               `json:"header_timeout,omitempty"`
	MaxConcurrent  *int                  `json:"max_concurrent,omitempty"`
	QueueSize      *int                  `json:"queue_size,omitempty"`
	QueueTimeout   *string               `json:"queue_timeout,omitempty"`
}

const (
	// FailureModeFailClosed rejects requests with 503 when Redis is unavailable (default).
	FailureModeFailClosed = "fail_closed"
	// FailureModeFailOpen admits requests unconditionally when Redis is unavailable.
	FailureModeFailOpen = "fail_open"
	// FailureModeBoundedLocal falls back to per-replica local limiters sized by EXPECTED_REPLICAS.
	FailureModeBoundedLocal = "bounded_local"
	// FailureModeLease acquires short-lived local token chunks from Redis (token_bucket only).
	FailureModeLease = "lease"
)

// PolicyConfig describes a named rate-limiting policy in the routes file.
type PolicyConfig struct {
	ID          string `json:"id"`
	Algorithm   string `json:"algorithm"`
	Limit       int    `json:"limit"`
	Per         string `json:"per,omitempty"`
	Burst       int    `json:"burst,omitempty"`
	Window      string `json:"window,omitempty"`
	FailureMode string `json:"failure_mode,omitempty"`
}

// APIKeyConfig binds a SHA-256 hashed API key to a rate-limit policy and log label.
// Raw API keys are never stored in configuration.
type APIKeyConfig struct {
	KeySHA256 string `json:"key_sha256"`
	Policy    string `json:"policy"`
	Label     string `json:"label"`
}

// RouteConfig describes a single host/path-prefix routing rule targeting a pool.
type RouteConfig struct {
	ID         string  `json:"id"`
	Host       string  `json:"host,omitempty"`
	PathPrefix string  `json:"path_prefix"`
	Pool       string  `json:"pool"`
	Policy     string  `json:"policy,omitempty"`
	Timeout    *string `json:"timeout,omitempty"`
}

// RouteValidationLimits supplies global environment ceilings used when validating routes
// and pool timeouts against server and proxy limits at startup and reload.
type RouteValidationLimits struct {
	WriteTimeout         time.Duration
	HeaderTimeoutCeiling time.Duration
}

// RoutesConfig is the top-level schema of the JSON routes configuration file.
type RoutesConfig struct {
	Pools    []PoolConfig   `json:"pools"`
	Policies []PolicyConfig `json:"policies,omitempty"`
	APIKeys  []APIKeyConfig `json:"api_keys,omitempty"`
	Routes   []RouteConfig  `json:"routes"`
}

// LoadRoutesFile reads and decodes a JSON routes file without validating semantic rules.
func LoadRoutesFile(path string) (RoutesConfig, error) {
	f, err := os.Open(path)
	if err != nil {
		return RoutesConfig{}, fmt.Errorf("open routes file %q: %w", path, err)
	}
	defer f.Close()

	cfg, err := DecodeRoutes(f)
	if err != nil {
		return RoutesConfig{}, fmt.Errorf("routes file %q: %w", path, err)
	}
	return cfg, nil
}

// DecodeRoutes decodes a single JSON document into RoutesConfig, rejecting unknown fields
// and any trailing data after the JSON object.
func DecodeRoutes(r io.Reader) (RoutesConfig, error) {
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()

	var cfg RoutesConfig
	if err := dec.Decode(&cfg); err != nil {
		return RoutesConfig{}, fmt.Errorf("decode routes json: %w", err)
	}

	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return RoutesConfig{}, errors.New("decode routes json: unexpected trailing data after JSON document")
		}
		return RoutesConfig{}, fmt.Errorf("decode routes json: trailing data: %w", err)
	}

	return cfg, nil
}

// ResolveHealthCheck applies defaults for omitted health_check fields and validates all constraints.
func ResolveHealthCheck(hc *HealthCheckConfig) (upstream.HealthCheckConfig, error) {
	res := upstream.DefaultHealthCheckConfig()
	if hc == nil {
		return res, nil
	}

	var errs []error

	if hc.Enabled != nil {
		res.Enabled = *hc.Enabled
	}

	if hc.Path != nil {
		res.Path = *hc.Path
	}
	if !strings.HasPrefix(res.Path, "/") || strings.ContainsAny(res.Path, " \t\r\n") {
		errs = append(errs, fmt.Errorf("path %q must start with \"/\"", res.Path))
	}

	intervalValid := true
	if hc.Interval != nil {
		d, err := time.ParseDuration(*hc.Interval)
		if err != nil {
			intervalValid = false
			errs = append(errs, fmt.Errorf("interval %q: invalid duration: %w", *hc.Interval, err))
		} else if d <= 0 {
			intervalValid = false
			errs = append(errs, fmt.Errorf("interval %q: must be greater than 0", *hc.Interval))
		} else {
			res.Interval = d
		}
	}

	timeoutValid := true
	if hc.Timeout != nil {
		d, err := time.ParseDuration(*hc.Timeout)
		if err != nil {
			timeoutValid = false
			errs = append(errs, fmt.Errorf("timeout %q: invalid duration: %w", *hc.Timeout, err))
		} else if d <= 0 {
			timeoutValid = false
			errs = append(errs, fmt.Errorf("timeout %q: must be greater than 0", *hc.Timeout))
		} else {
			res.Timeout = d
		}
	}

	if intervalValid && timeoutValid && res.Timeout >= res.Interval {
		errs = append(errs, fmt.Errorf("timeout (%s) must be less than interval (%s)", res.Timeout, res.Interval))
	}

	if hc.UnhealthyThreshold != nil {
		res.UnhealthyThreshold = *hc.UnhealthyThreshold
	}
	if res.UnhealthyThreshold < 1 {
		errs = append(errs, fmt.Errorf("unhealthy_threshold (%d) must be >= 1", res.UnhealthyThreshold))
	}

	if hc.HealthyThreshold != nil {
		res.HealthyThreshold = *hc.HealthyThreshold
	}
	if res.HealthyThreshold < 1 {
		errs = append(errs, fmt.Errorf("healthy_threshold (%d) must be >= 1", res.HealthyThreshold))
	}

	if len(errs) > 0 {
		return upstream.HealthCheckConfig{}, errors.Join(errs...)
	}
	return res, nil
}

// ResolveCircuitBreaker converts optional pool circuit_breaker JSON config into a validated
// breaker.Config, applying Module 12 defaults for omitted fields.
func ResolveCircuitBreaker(cb *CircuitBreakerConfig) (breaker.Config, error) {
	res := breaker.DefaultConfig()
	if cb == nil {
		return res, nil
	}

	var errs []error
	if cb.Enabled != nil {
		res.Enabled = *cb.Enabled
	}
	if cb.Window != nil {
		d, err := time.ParseDuration(*cb.Window)
		if err != nil {
			errs = append(errs, fmt.Errorf("window %q: invalid duration: %w", *cb.Window, err))
		} else if d <= 0 {
			errs = append(errs, fmt.Errorf("window %q: must be > 0", *cb.Window))
		} else {
			res.Window = d
		}
	}
	if cb.MinRequests != nil {
		res.MinRequests = *cb.MinRequests
	}
	if cb.FailureRatio != nil {
		res.FailureRatio = *cb.FailureRatio
	}

	openValid := true
	if cb.OpenTimeout != nil {
		d, err := time.ParseDuration(*cb.OpenTimeout)
		if err != nil {
			openValid = false
			errs = append(errs, fmt.Errorf("open_timeout %q: invalid duration: %w", *cb.OpenTimeout, err))
		} else if d <= 0 {
			openValid = false
			errs = append(errs, fmt.Errorf("open_timeout %q: must be > 0", *cb.OpenTimeout))
		} else {
			res.OpenTimeout = d
		}
	}
	maxValid := true
	if cb.MaxOpenTimeout != nil {
		d, err := time.ParseDuration(*cb.MaxOpenTimeout)
		if err != nil {
			maxValid = false
			errs = append(errs, fmt.Errorf("max_open_timeout %q: invalid duration: %w", *cb.MaxOpenTimeout, err))
		} else if d <= 0 {
			maxValid = false
			errs = append(errs, fmt.Errorf("max_open_timeout %q: must be > 0", *cb.MaxOpenTimeout))
		} else {
			res.MaxOpenTimeout = d
		}
	}
	if openValid && maxValid && res.OpenTimeout > res.MaxOpenTimeout {
		errs = append(errs, fmt.Errorf("open_timeout (%s) must be <= max_open_timeout (%s)", res.OpenTimeout, res.MaxOpenTimeout))
	}

	if cb.HalfOpenMaxRequests != nil {
		res.HalfOpenMaxRequests = *cb.HalfOpenMaxRequests
	}
	if cb.HalfOpenSuccesses != nil {
		res.HalfOpenSuccesses = *cb.HalfOpenSuccesses
	}
	if cb.FailureStatuses != nil {
		res.FailureStatuses = append([]int(nil), cb.FailureStatuses...)
	}

	if err := res.Validate(); err != nil {
		errs = append(errs, err)
	}
	if len(errs) > 0 {
		return breaker.Config{}, errors.Join(errs...)
	}
	return res, nil
}

const maxRetryBodyBytesLimit = 1 << 20 // 1 MiB

// ResolveRetry converts optional pool retry JSON config into a validated upstream.RetryPolicy,
// applying Module 12 defaults for omitted fields.
func ResolveRetry(rc *RetryConfig) (upstream.RetryPolicy, error) {
	res := upstream.RetryPolicy{
		Enabled:            false,
		MaxAttempts:        2,
		BackoffBase:        25 * time.Millisecond,
		BackoffMax:         250 * time.Millisecond,
		BudgetRatio:        0.1,
		BudgetMinPerSecond: 1,
		Methods: map[string]bool{
			"GET":     true,
			"HEAD":    true,
			"OPTIONS": true,
		},
		Statuses: map[int]bool{
			502: true,
			503: true,
		},
		MaxRetryBodyBytes: 0,
	}
	if rc == nil {
		return res, nil
	}

	var errs []error
	if rc.Enabled != nil {
		res.Enabled = *rc.Enabled
	}
	if rc.MaxAttempts != nil {
		res.MaxAttempts = *rc.MaxAttempts
	}
	if res.MaxAttempts < 1 || res.MaxAttempts > 4 {
		errs = append(errs, fmt.Errorf("max_attempts (%d) must be between 1 and 4", res.MaxAttempts))
	}

	baseValid := true
	if rc.BackoffBase != nil {
		d, err := time.ParseDuration(*rc.BackoffBase)
		if err != nil {
			baseValid = false
			errs = append(errs, fmt.Errorf("backoff_base %q: invalid duration: %w", *rc.BackoffBase, err))
		} else if d <= 0 {
			baseValid = false
			errs = append(errs, fmt.Errorf("backoff_base %q: must be > 0", *rc.BackoffBase))
		} else {
			res.BackoffBase = d
		}
	}
	maxValid := true
	if rc.BackoffMax != nil {
		d, err := time.ParseDuration(*rc.BackoffMax)
		if err != nil {
			maxValid = false
			errs = append(errs, fmt.Errorf("backoff_max %q: invalid duration: %w", *rc.BackoffMax, err))
		} else if d <= 0 {
			maxValid = false
			errs = append(errs, fmt.Errorf("backoff_max %q: must be > 0", *rc.BackoffMax))
		} else {
			res.BackoffMax = d
		}
	}
	if baseValid && maxValid && res.BackoffBase > res.BackoffMax {
		errs = append(errs, fmt.Errorf("backoff_base (%s) must be <= backoff_max (%s)", res.BackoffBase, res.BackoffMax))
	}

	if rc.BudgetRatio != nil {
		res.BudgetRatio = *rc.BudgetRatio
	}
	if math.IsNaN(res.BudgetRatio) || res.BudgetRatio < 0 || res.BudgetRatio > 1 {
		errs = append(errs, fmt.Errorf("budget_ratio (%v) must be in [0, 1]", res.BudgetRatio))
	}
	if rc.BudgetMinPerSecond != nil {
		res.BudgetMinPerSecond = *rc.BudgetMinPerSecond
	}
	if res.BudgetMinPerSecond < 0 {
		errs = append(errs, fmt.Errorf("budget_min_per_second (%d) must be >= 0", res.BudgetMinPerSecond))
	}

	if rc.Methods != nil {
		methods := make(map[string]bool, len(rc.Methods))
		for _, m := range rc.Methods {
			switch m {
			case "GET", "HEAD", "OPTIONS", "PUT", "DELETE":
				methods[m] = true
			case "POST", "PATCH":
				errs = append(errs, fmt.Errorf("method %q rejected: non-idempotent mutating requests risk duplicate side effects on retry", m))
			default:
				errs = append(errs, fmt.Errorf("method %q invalid (allowed uppercase safe/idempotent methods: GET, HEAD, OPTIONS, PUT, DELETE)", m))
			}
		}
		res.Methods = methods
	}

	if rc.Statuses != nil {
		statuses := make(map[int]bool, len(rc.Statuses))
		for i, code := range rc.Statuses {
			if code < 100 || code > 599 {
				errs = append(errs, fmt.Errorf("statuses[%d]=%d must be in 100-599", i, code))
			} else {
				statuses[code] = true
			}
		}
		res.Statuses = statuses
	}

	if rc.MaxRetryBodyBytes != nil {
		res.MaxRetryBodyBytes = *rc.MaxRetryBodyBytes
	}
	if res.MaxRetryBodyBytes < 0 || res.MaxRetryBodyBytes > maxRetryBodyBytesLimit {
		errs = append(errs, fmt.Errorf("max_retry_body_bytes (%d) must be in [0, %d]", res.MaxRetryBodyBytes, maxRetryBodyBytesLimit))
	}

	if len(errs) > 0 {
		return upstream.RetryPolicy{}, errors.Join(errs...)
	}
	return res, nil
}

type routeConflictKey struct {
	host       string
	pathPrefix string
}

const defaultPoolQueueTimeout = 50 * time.Millisecond

// ResolvePoolOverload converts optional pool bulkhead/queue fields into a validated overload.Config.
func ResolvePoolOverload(pc PoolConfig) (overload.Config, error) {
	var errs []error
	res := overload.Config{}
	if pc.MaxConcurrent != nil {
		res.MaxConcurrent = *pc.MaxConcurrent
	}
	if pc.QueueSize != nil {
		res.QueueSize = *pc.QueueSize
	}
	if pc.QueueTimeout != nil {
		d, err := time.ParseDuration(*pc.QueueTimeout)
		if err != nil {
			errs = append(errs, fmt.Errorf("queue_timeout %q: invalid duration: %w", *pc.QueueTimeout, err))
		} else {
			res.QueueTimeout = d
		}
	} else if res.QueueSize > 0 {
		res.QueueTimeout = defaultPoolQueueTimeout
	}

	if err := res.Validate(); err != nil {
		errs = append(errs, err)
	}
	if len(errs) > 0 {
		return overload.Config{}, errors.Join(errs...)
	}
	return res, nil
}

// ResolvePoolHeaderTimeout parses optional pool header_timeout and verifies it is > 0 and
// within ceiling (when ceiling > 0). Returns 0 when header_timeout is omitted.
func ResolvePoolHeaderTimeout(raw *string, ceiling time.Duration) (time.Duration, error) {
	if raw == nil {
		return 0, nil
	}
	d, err := time.ParseDuration(*raw)
	if err != nil {
		return 0, fmt.Errorf("header_timeout %q: invalid duration: %w", *raw, err)
	}
	if d <= 0 {
		return 0, fmt.Errorf("header_timeout %q: must be > 0", *raw)
	}
	if ceiling > 0 && d > ceiling {
		return 0, fmt.Errorf("header_timeout (%s) must be <= global UPSTREAM_RESPONSE_HEADER_TIMEOUT ceiling (%s)", d, ceiling)
	}
	return d, nil
}

// ResolveRouteTimeout parses optional route timeout and verifies it is > 0 and
// strictly less than writeTimeout (when writeTimeout > 0). Returns 0 when omitted.
func ResolveRouteTimeout(raw *string, writeTimeout time.Duration) (time.Duration, error) {
	if raw == nil {
		return 0, nil
	}
	d, err := time.ParseDuration(*raw)
	if err != nil {
		return 0, fmt.Errorf("timeout %q: invalid duration: %w", *raw, err)
	}
	if d <= 0 {
		return 0, fmt.Errorf("timeout %q: must be > 0", *raw)
	}
	if writeTimeout > 0 && d >= writeTimeout {
		return 0, fmt.Errorf("timeout (%s) must be < WRITE_TIMEOUT (%s)", d, writeTimeout)
	}
	return d, nil
}

// Validate checks all pools, instances, health checks, resilience settings, and routes in cfg.
func Validate(cfg RoutesConfig) error {
	return ValidateWithLimits(cfg, RouteValidationLimits{})
}

// ValidateWithLimits checks all pools, instances, overload caps, policies, keys, and routes in cfg,
// cross-checking per-route and per-pool timeouts against global env ceilings when supplied.
func ValidateWithLimits(cfg RoutesConfig, limits RouteValidationLimits) error {
	var errs []error

	poolNames := make(map[string]struct{}, len(cfg.Pools))
	for i, pool := range cfg.Pools {
		poolLabel := pool.Name
		if strings.TrimSpace(pool.Name) == "" {
			poolLabel = fmt.Sprintf("pool[%d]", i)
			errs = append(errs, fmt.Errorf("%s: pool name must not be empty", poolLabel))
		} else {
			if _, exists := poolNames[pool.Name]; exists {
				errs = append(errs, fmt.Errorf("pool %q: duplicate pool name", pool.Name))
			}
			poolNames[pool.Name] = struct{}{}
		}

		if _, err := ResolveHealthCheck(pool.HealthCheck); err != nil {
			errs = append(errs, fmt.Errorf("pool %q health_check: %w", poolLabel, err))
		}
		if _, err := ResolveCircuitBreaker(pool.CircuitBreaker); err != nil {
			errs = append(errs, fmt.Errorf("pool %q circuit_breaker: %w", poolLabel, err))
		}
		if _, err := ResolveRetry(pool.Retry); err != nil {
			errs = append(errs, fmt.Errorf("pool %q retry: %w", poolLabel, err))
		}
		if _, err := ResolvePoolHeaderTimeout(pool.HeaderTimeout, limits.HeaderTimeoutCeiling); err != nil {
			errs = append(errs, fmt.Errorf("pool %q: %w", poolLabel, err))
		}
		if _, err := ResolvePoolOverload(pool); err != nil {
			errs = append(errs, fmt.Errorf("pool %q: %w", poolLabel, err))
		}

		if len(pool.Instances) == 0 {
			errs = append(errs, fmt.Errorf("pool %q: must have at least 1 instance", poolLabel))
			continue
		}
		if len(pool.Instances) > upstream.MaxPoolInstances {
			errs = append(errs, fmt.Errorf("pool %q: has %d instances, maximum allowed is %d (uint64 exclusion bitmask limit)", poolLabel, len(pool.Instances), upstream.MaxPoolInstances))
		}

		seenURLs := make(map[string]struct{}, len(pool.Instances))
		for j, inst := range pool.Instances {
			u, err := upstream.ParseInstanceURL(inst.URL)
			if err != nil {
				errs = append(errs, fmt.Errorf("pool %q instance[%d]: %w", poolLabel, j, err))
				continue
			}

			canonical := canonicalURL(u)
			if _, dup := seenURLs[canonical]; dup {
				errs = append(errs, fmt.Errorf("pool %q instance[%d]: duplicate instance url %q", poolLabel, j, inst.URL))
				continue
			}
			seenURLs[canonical] = struct{}{}
		}
	}

	policyIDs := make(map[string]struct{}, len(cfg.Policies))
	for i, pol := range cfg.Policies {
		polLabel := pol.ID
		if strings.TrimSpace(pol.ID) == "" {
			polLabel = fmt.Sprintf("policies[%d]", i)
			errs = append(errs, fmt.Errorf("%s: policy id must not be empty", polLabel))
		} else {
			if !policyIDRegexp.MatchString(pol.ID) {
				errs = append(errs, fmt.Errorf("policy %q: id must match ^[a-z0-9][a-z0-9_-]{0,63}$", pol.ID))
			}
			if _, exists := policyIDs[pol.ID]; exists {
				errs = append(errs, fmt.Errorf("policy %q: duplicate policy id", pol.ID))
			}
			policyIDs[pol.ID] = struct{}{}
		}
		validatePolicyConfig(polLabel, pol, &errs)
	}

	seenKeyHashes := make(map[[32]byte]string, len(cfg.APIKeys))
	seenKeyLabels := make(map[string]struct{}, len(cfg.APIKeys))
	for i, ak := range cfg.APIKeys {
		label := ak.Label
		if strings.TrimSpace(ak.Label) == "" {
			label = fmt.Sprintf("api_keys[%d]", i)
			errs = append(errs, fmt.Errorf("%s: label must not be empty", label))
		} else {
			if _, exists := seenKeyLabels[ak.Label]; exists {
				errs = append(errs, fmt.Errorf("api_key %q: duplicate label", ak.Label))
			}
			seenKeyLabels[ak.Label] = struct{}{}
		}

		// Never include key_sha256 in error messages.
		if len(ak.KeySHA256) != 64 {
			errs = append(errs, fmt.Errorf("api_key %q: key_sha256 must be 64 hex characters", label))
		} else if decoded, err := hex.DecodeString(ak.KeySHA256); err != nil || len(decoded) != 32 {
			errs = append(errs, fmt.Errorf("api_key %q: key_sha256 is not valid hex", label))
		} else {
			var sum [32]byte
			copy(sum[:], decoded)
			if otherLabel, exists := seenKeyHashes[sum]; exists {
				errs = append(errs, fmt.Errorf("api_key %q: duplicate key_sha256 (already used by %q)", label, otherLabel))
			} else {
				seenKeyHashes[sum] = label
			}
		}

		if strings.TrimSpace(ak.Policy) == "" {
			errs = append(errs, fmt.Errorf("api_key %q: policy must not be empty", label))
		} else if _, exists := policyIDs[ak.Policy]; !exists {
			errs = append(errs, fmt.Errorf("api_key %q: references unknown policy %q", label, ak.Policy))
		}
	}

	routeIDs := make(map[string]struct{}, len(cfg.Routes))
	seenKeys := make(map[routeConflictKey]string, len(cfg.Routes))

	for i, rt := range cfg.Routes {
		routeLabel := rt.ID
		if strings.TrimSpace(rt.ID) == "" {
			routeLabel = fmt.Sprintf("route[%d]", i)
			errs = append(errs, fmt.Errorf("%s: route id must not be empty", routeLabel))
		} else {
			if _, exists := routeIDs[rt.ID]; exists {
				errs = append(errs, fmt.Errorf("route %q: duplicate route id", rt.ID))
			}
			routeIDs[rt.ID] = struct{}{}
		}

		prefixValid := true
		if err := validatePathPrefix(rt.PathPrefix); err != nil {
			prefixValid = false
			errs = append(errs, fmt.Errorf("route %q: %w", routeLabel, err))
		}

		hostValid := true
		if rt.Host != "" {
			if err := validateRouteHost(rt.Host); err != nil {
				hostValid = false
				errs = append(errs, fmt.Errorf("route %q: %w", routeLabel, err))
			}
		}

		if strings.TrimSpace(rt.Pool) == "" {
			errs = append(errs, fmt.Errorf("route %q: pool must not be empty", routeLabel))
		} else if _, exists := poolNames[rt.Pool]; !exists {
			errs = append(errs, fmt.Errorf("route %q: references unknown pool %q", routeLabel, rt.Pool))
		}

		if rt.Policy != "" {
			if _, exists := policyIDs[rt.Policy]; !exists {
				errs = append(errs, fmt.Errorf("route %q: references unknown policy %q", routeLabel, rt.Policy))
			}
		}

		if _, err := ResolveRouteTimeout(rt.Timeout, limits.WriteTimeout); err != nil {
			errs = append(errs, fmt.Errorf("route %q: %w", routeLabel, err))
		}

		if prefixValid && hostValid {
			key := routeConflictKey{
				host:       rt.Host,
				pathPrefix: normalizePrefix(rt.PathPrefix),
			}
			if otherID, conflict := seenKeys[key]; conflict {
				errs = append(errs, fmt.Errorf(
					"route %q: conflicts with route %q on (host=%q, path_prefix=%q)",
					routeLabel, otherID, rt.Host, rt.PathPrefix,
				))
			} else {
				seenKeys[key] = routeLabel
			}
		}
	}

	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	return nil
}

func validatePolicyConfig(label string, pol PolicyConfig, errs *[]error) {
	switch pol.Algorithm {
	case "token_bucket":
		if pol.Limit <= 0 {
			*errs = append(*errs, fmt.Errorf("policy %q: token_bucket limit (%d) must be > 0", label, pol.Limit))
		}
		if strings.TrimSpace(pol.Per) == "" {
			*errs = append(*errs, fmt.Errorf("policy %q: token_bucket requires per duration", label))
		} else if d, err := time.ParseDuration(pol.Per); err != nil {
			*errs = append(*errs, fmt.Errorf("policy %q: per %q invalid duration: %w", label, pol.Per, err))
		} else if d <= 0 {
			*errs = append(*errs, fmt.Errorf("policy %q: per %q must be > 0", label, pol.Per))
		}
		if pol.Burst < 1 {
			*errs = append(*errs, fmt.Errorf("policy %q: token_bucket burst (%d) must be >= 1", label, pol.Burst))
		}
		if pol.Window != "" {
			*errs = append(*errs, fmt.Errorf("policy %q: token_bucket must not specify window", label))
		}
	case "sliding_window":
		if pol.Limit < 1 {
			*errs = append(*errs, fmt.Errorf("policy %q: sliding_window limit (%d) must be >= 1", label, pol.Limit))
		}
		if strings.TrimSpace(pol.Window) == "" {
			*errs = append(*errs, fmt.Errorf("policy %q: sliding_window requires window duration", label))
		} else if d, err := time.ParseDuration(pol.Window); err != nil {
			*errs = append(*errs, fmt.Errorf("policy %q: window %q invalid duration: %w", label, pol.Window, err))
		} else if d <= 0 {
			*errs = append(*errs, fmt.Errorf("policy %q: window %q must be > 0", label, pol.Window))
		}
		if pol.Per != "" || pol.Burst != 0 {
			*errs = append(*errs, fmt.Errorf("policy %q: sliding_window must not specify per or burst", label))
		}
	default:
		*errs = append(*errs, fmt.Errorf("policy %q: unsupported algorithm %q (must be token_bucket or sliding_window)", label, pol.Algorithm))
	}

	switch pol.FailureMode {
	case "", FailureModeFailClosed, FailureModeFailOpen, FailureModeBoundedLocal:
	case FailureModeLease:
		if pol.Algorithm != "token_bucket" {
			*errs = append(*errs, fmt.Errorf("policy %q: failure_mode %q is only supported for token_bucket policies", label, pol.FailureMode))
		}
	default:
		*errs = append(*errs, fmt.Errorf("policy %q: invalid failure_mode %q (must be fail_open, fail_closed, bounded_local, or lease)", label, pol.FailureMode))
	}
}

func validatePathPrefix(prefix string) error {
	if !strings.HasPrefix(prefix, "/") {
		return fmt.Errorf("path_prefix %q must start with \"/\"", prefix)
	}
	for _, forbidden := range []string{"..", "//", "?", "#"} {
		if strings.Contains(prefix, forbidden) {
			return fmt.Errorf("path_prefix %q must not contain %q", prefix, forbidden)
		}
	}
	return nil
}

func validateRouteHost(host string) error {
	if strings.TrimSpace(host) != host {
		return fmt.Errorf("host %q must not contain leading or trailing whitespace", host)
	}
	if strings.Contains(host, "://") {
		return fmt.Errorf("host %q must not include a scheme", host)
	}
	if strings.Contains(host, ":") {
		return fmt.Errorf("host %q must not include a port", host)
	}
	if strings.ContainsAny(host, "/?# ") {
		return fmt.Errorf("host %q must be a bare hostname", host)
	}
	if host != strings.ToLower(host) {
		return fmt.Errorf("host %q must be lowercase-normalized", host)
	}
	return nil
}

func normalizePrefix(prefix string) string {
	if len(prefix) > 1 {
		return strings.TrimRight(prefix, "/")
	}
	return prefix
}

func canonicalURL(u *url.URL) string {
	return strings.ToLower(u.Scheme) + "://" + strings.ToLower(u.Host)
}
