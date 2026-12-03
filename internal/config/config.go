// Package config loads and validates gateway configuration from environment variables and route files.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/netip"
	"os"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/clientip"
)

const (
	// LimiterBackendLocal runs rate limiters in process memory (Module 05-07).
	LimiterBackendLocal = "local"
	// LimiterBackendRedis runs distributed Lua rate limiters backed by Redis (Module 09-10).
	LimiterBackendRedis = "redis"

	// AccessLogModeAll emits an access log record for every request.
	AccessLogModeAll = "all"
	// AccessLogModeErrorsAndSlow emits access logs for errors (status >= 400), slow requests, and sampled 2xx/3xx requests.
	AccessLogModeErrorsAndSlow = "errors_and_slow"
	// AccessLogModeOff disables request access logs while still emitting startup, panic, and shutdown logs.
	AccessLogModeOff = "off"

	envListenAddr                  = "GATEWAY_LISTEN_ADDR"
	envAdminAddr                   = "GATEWAY_ADMIN_ADDR"
	envRoutesFile                  = "GATEWAY_ROUTES_FILE"
	envTrustedProxies              = "GATEWAY_TRUSTED_PROXIES"
	envLimiterMaxKeys              = "GATEWAY_LIMITER_MAX_KEYS"
	envLimiterBackend              = "GATEWAY_LIMITER_BACKEND"
	envInstanceID                  = "GATEWAY_INSTANCE_ID"
	envShutdownTimeout             = "GATEWAY_SHUTDOWN_TIMEOUT"
	envReadHeaderTimeout           = "GATEWAY_READ_HEADER_TIMEOUT"
	envReadTimeout                 = "GATEWAY_READ_TIMEOUT"
	envWriteTimeout                = "GATEWAY_WRITE_TIMEOUT"
	envIdleTimeout                 = "GATEWAY_IDLE_TIMEOUT"
	envRequestTimeout              = "GATEWAY_REQUEST_TIMEOUT"
	envMaxConnections              = "GATEWAY_MAX_CONNECTIONS"
	envMaxInFlight                 = "GATEWAY_MAX_IN_FLIGHT"
	envQueueSize                   = "GATEWAY_QUEUE_SIZE"
	envQueueTimeout                = "GATEWAY_QUEUE_TIMEOUT"
	envMaxRequestBodyBytes         = "GATEWAY_MAX_REQUEST_BODY_BYTES"
	envMaxHeaderBytes              = "GATEWAY_MAX_HEADER_BYTES"
	envLogLevel                    = "GATEWAY_LOG_LEVEL"
	envLogFormat                   = "GATEWAY_LOG_FORMAT"
	envAccessLogMode               = "GATEWAY_ACCESS_LOG_MODE"
	envAccessLogSlowThreshold      = "GATEWAY_ACCESS_LOG_SLOW_THRESHOLD"
	envAccessLogSampleRate         = "GATEWAY_ACCESS_LOG_SAMPLE_RATE"
	envAccessLogMaxPerSecond       = "GATEWAY_ACCESS_LOG_MAX_PER_SECOND"
	envUpstreamDialTimeout         = "GATEWAY_UPSTREAM_DIAL_TIMEOUT"
	envUpstreamTLSHandshakeTimeout = "GATEWAY_UPSTREAM_TLS_HANDSHAKE_TIMEOUT"
	envUpstreamRespHeaderTimeout   = "GATEWAY_UPSTREAM_RESPONSE_HEADER_TIMEOUT"
	envUpstreamIdleConnTimeout     = "GATEWAY_UPSTREAM_IDLE_CONN_TIMEOUT"
	envUpstreamMaxIdleConns        = "GATEWAY_UPSTREAM_MAX_IDLE_CONNS"
	envUpstreamMaxIdleConnsPerHost = "GATEWAY_UPSTREAM_MAX_IDLE_CONNS_PER_HOST"

	envRedisAddr           = "GATEWAY_REDIS_ADDR"
	envRedisPassword       = "GATEWAY_REDIS_PASSWORD"
	envRedisDB             = "GATEWAY_REDIS_DB"
	envRedisKeyPrefix      = "GATEWAY_REDIS_KEY_PREFIX"
	envRedisPoolSize       = "GATEWAY_REDIS_POOL_SIZE"
	envRedisMinIdleConns   = "GATEWAY_REDIS_MIN_IDLE_CONNS"
	envRedisDialTimeout    = "GATEWAY_REDIS_DIAL_TIMEOUT"
	envRedisReadTimeout    = "GATEWAY_REDIS_READ_TIMEOUT"
	envRedisWriteTimeout   = "GATEWAY_REDIS_WRITE_TIMEOUT"
	envRedisPoolTimeout    = "GATEWAY_REDIS_POOL_TIMEOUT"
	envRedisOpTimeout      = "GATEWAY_REDIS_OP_TIMEOUT"
	envRedisRequireOnStart = "GATEWAY_REDIS_REQUIRE_ON_START"

	envRedisFailureThreshold = "GATEWAY_REDIS_FAILURE_THRESHOLD"
	envRedisProbeInterval    = "GATEWAY_REDIS_PROBE_INTERVAL"
	envRedisProbeMaxInterval = "GATEWAY_REDIS_PROBE_MAX_INTERVAL"
	envExpectedReplicas      = "GATEWAY_EXPECTED_REPLICAS"
	envFallbackSafetyPercent = "GATEWAY_FALLBACK_SAFETY_PERCENT"
	envLeaseTTL              = "GATEWAY_LEASE_TTL"

	envPprofEnabled       = "GATEWAY_PPROF_ENABLED"
	envPprofMutexFraction = "GATEWAY_PPROF_MUTEX_FRACTION"
	envPprofBlockRate     = "GATEWAY_PPROF_BLOCK_RATE"

	defaultListenAddr                  = ":8080"
	defaultAdminAddr                   = "127.0.0.1:9102"
	defaultLimiterMaxKeys              = 100_000
	defaultShutdownTimeout             = 15 * time.Second
	defaultReadHeaderTimeout           = 5 * time.Second
	defaultReadTimeout                 = 30 * time.Second
	defaultWriteTimeout                = 60 * time.Second
	defaultIdleTimeout                 = 120 * time.Second
	defaultRequestTimeout              = 30 * time.Second
	defaultMaxConnections              = 10_000
	defaultMaxInFlight                 = 5_000
	defaultQueueSize                   = 0
	defaultQueueTimeout                = 100 * time.Millisecond
	defaultMaxRequestBodyBytes         = int64(10 * 1024 * 1024) // 10485760
	defaultMaxHeaderBytes              = 64 * 1024               // 65536
	defaultLogLevel                    = "info"
	defaultLogFormat                   = "json"
	defaultAccessLogMode               = AccessLogModeAll
	defaultAccessLogSlowThreshold      = 1 * time.Second
	defaultAccessLogSampleRate         = 0.0
	defaultAccessLogMaxPerSecond       = 50
	defaultUpstreamDialTimeout         = 2 * time.Second
	defaultUpstreamTLSHandshakeTimeout = 5 * time.Second
	defaultUpstreamRespHeaderTimeout   = 10 * time.Second
	defaultUpstreamIdleConnTimeout     = 90 * time.Second
	defaultUpstreamMaxIdleConns        = 512
	defaultUpstreamMaxIdleConnsPerHost = 128

	defaultRedisDB           = 0
	defaultRedisKeyPrefix    = "rl"
	defaultRedisMinIdleConns = 4
	defaultRedisDialTimeout  = 200 * time.Millisecond
	defaultRedisReadTimeout  = 50 * time.Millisecond
	defaultRedisWriteTimeout = 50 * time.Millisecond
	defaultRedisPoolTimeout  = 25 * time.Millisecond
	defaultRedisOpTimeout    = 50 * time.Millisecond

	defaultRedisFailureThreshold = 5
	defaultRedisProbeInterval    = 1 * time.Second
	defaultRedisProbeMaxInterval = 10 * time.Second
	defaultExpectedReplicas      = 0
	defaultFallbackSafetyPercent = 80
	defaultLeaseTTL              = 2 * time.Second
)

var (
	redisKeyPrefixRegexp = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,31}$`)
	instanceIDRegexp     = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)
)

// DefaultInstanceID resolves the default gateway instance identifier from the OS hostname,
// falling back to "unknown" if hostname lookup fails or produces an invalid identifier.
func DefaultInstanceID() string {
	h, err := os.Hostname()
	if err != nil || !instanceIDRegexp.MatchString(h) {
		return "unknown"
	}
	return h
}

// ServerConfig holds HTTP server, request lifecycle timeout, and overload/backpressure settings.
type ServerConfig struct {
	ListenAddr          string
	ShutdownTimeout     time.Duration
	ReadHeaderTimeout   time.Duration
	ReadTimeout         time.Duration
	WriteTimeout        time.Duration
	IdleTimeout         time.Duration
	RequestTimeout      time.Duration
	MaxConnections      int
	MaxInFlight         int
	QueueSize           int
	QueueTimeout        time.Duration
	MaxRequestBodyBytes int64
	MaxHeaderBytes      int
}

// ProxyConfig holds upstream transport connection pool settings shared across all pools.
type ProxyConfig struct {
	DialTimeout           time.Duration
	TLSHandshakeTimeout   time.Duration
	ResponseHeaderTimeout time.Duration
	IdleConnTimeout       time.Duration
	MaxIdleConns          int
	MaxIdleConnsPerHost   int
}

// LogConfig holds settings for structured logging and access-log volume control.
type LogConfig struct {
	Level                  string
	Format                 string
	AccessLogMode          string
	AccessLogSlowThreshold time.Duration
	AccessLogSampleRate    float64
	AccessLogMaxPerSecond  int
}

// LogValue implements slog.LogValuer for LogConfig.
func (l LogConfig) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("level", l.Level),
		slog.String("format", l.Format),
		slog.String("access_log_mode", l.AccessLogMode),
		slog.Duration("access_log_slow_threshold", l.AccessLogSlowThreshold),
		slog.Float64("access_log_sample_rate", l.AccessLogSampleRate),
		slog.Int("access_log_max_per_second", l.AccessLogMaxPerSecond),
	)
}

// RedisConfig holds Redis client connection, pool, and timeout settings.
// Password is redacted in String, Format, and LogValue so secrets never leak.
type RedisConfig struct {
	Addr           string
	Password       string
	DB             int
	KeyPrefix      string
	PoolSize       int
	MinIdleConns   int
	DialTimeout    time.Duration
	ReadTimeout    time.Duration
	WriteTimeout   time.Duration
	PoolTimeout    time.Duration
	OpTimeout      time.Duration
	RequireOnStart bool
}

// String returns a redacted representation of RedisConfig.
func (r RedisConfig) String() string {
	return fmt.Sprintf(
		"{Addr:%s Password:%s DB:%d KeyPrefix:%s PoolSize:%d MinIdleConns:%d DialTimeout:%s ReadTimeout:%s WriteTimeout:%s PoolTimeout:%s OpTimeout:%s RequireOnStart:%t}",
		r.Addr, redactedPassword(r.Password), r.DB, r.KeyPrefix,
		r.PoolSize, r.MinIdleConns, r.DialTimeout, r.ReadTimeout,
		r.WriteTimeout, r.PoolTimeout, r.OpTimeout, r.RequireOnStart,
	)
}

// Format implements fmt.Formatter so %v, %+v, %#v, and %s always redact Password.
func (r RedisConfig) Format(f fmt.State, _ rune) {
	_, _ = fmt.Fprint(f, r.String())
}

// LogValue implements slog.LogValuer so structured logs always redact Password.
func (r RedisConfig) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("addr", r.Addr),
		slog.String("password", redactedPassword(r.Password)),
		slog.Int("db", r.DB),
		slog.String("key_prefix", r.KeyPrefix),
		slog.Int("pool_size", r.PoolSize),
		slog.Int("min_idle_conns", r.MinIdleConns),
		slog.Duration("dial_timeout", r.DialTimeout),
		slog.Duration("read_timeout", r.ReadTimeout),
		slog.Duration("write_timeout", r.WriteTimeout),
		slog.Duration("pool_timeout", r.PoolTimeout),
		slog.Duration("op_timeout", r.OpTimeout),
		slog.Bool("require_on_start", r.RequireOnStart),
	)
}

func redactedPassword(pw string) string {
	if pw == "" {
		return ""
	}
	return "[REDACTED]"
}

// FallbackConfig holds Redis outage detection, local fallback sizing, and lease parameters.
// Defaults are initial values intended for load tuning in Module 17.
type FallbackConfig struct {
	RedisFailureThreshold int
	RedisProbeInterval    time.Duration
	RedisProbeMaxInterval time.Duration
	ExpectedReplicas      int
	SafetyPercent         int
	LeaseTTL              time.Duration
}

// PprofConfig controls runtime pprof endpoints on the isolated admin listener and process-global
// mutex/block sampling rates. MutexFraction and BlockRate apply global runtime overhead when > 0.
type PprofConfig struct {
	Enabled       bool
	MutexFraction int
	BlockRate     int // nanoseconds; 1 records every blocking event
}

// Config holds the complete validated configuration for the gateway.
type Config struct {
	AdminAddr      string
	RoutesFile     string
	TrustedProxies []netip.Prefix
	LimiterMaxKeys int
	LimiterBackend string
	InstanceID     string
	Server         ServerConfig
	Proxy          ProxyConfig
	Log            LogConfig
	Redis          RedisConfig
	Fallback       FallbackConfig
	Pprof          PprofConfig
}

// String returns a redacted representation of Config.
func (c Config) String() string {
	return fmt.Sprintf(
		"{AdminAddr:%s RoutesFile:%s TrustedProxies:%v LimiterMaxKeys:%d LimiterBackend:%s InstanceID:%s Server:%+v Proxy:%+v Log:%+v Redis:%s Fallback:%+v Pprof:%+v}",
		c.AdminAddr, c.RoutesFile, c.TrustedProxies, c.LimiterMaxKeys, c.LimiterBackend, c.InstanceID, c.Server, c.Proxy, c.Log, c.Redis.String(), c.Fallback, c.Pprof,
	)
}

// Format implements fmt.Formatter so %v, %+v, %#v, and %s always redact Redis secrets.
func (c Config) Format(f fmt.State, _ rune) {
	_, _ = fmt.Fprint(f, c.String())
}

// LogValue implements slog.LogValuer so structured logs always redact Redis secrets.
func (c Config) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("admin_addr", c.AdminAddr),
		slog.String("routes_file", c.RoutesFile),
		slog.Int("limiter_max_keys", c.LimiterMaxKeys),
		slog.String("limiter_backend", c.LimiterBackend),
		slog.String("instance_id", c.InstanceID),
		slog.Group("server",
			slog.String("listen_addr", c.Server.ListenAddr),
			slog.Duration("shutdown_timeout", c.Server.ShutdownTimeout),
			slog.Duration("read_header_timeout", c.Server.ReadHeaderTimeout),
			slog.Duration("read_timeout", c.Server.ReadTimeout),
			slog.Duration("write_timeout", c.Server.WriteTimeout),
			slog.Duration("idle_timeout", c.Server.IdleTimeout),
			slog.Duration("request_timeout", c.Server.RequestTimeout),
			slog.Int("max_connections", c.Server.MaxConnections),
			slog.Int("max_in_flight", c.Server.MaxInFlight),
			slog.Int("queue_size", c.Server.QueueSize),
			slog.Duration("queue_timeout", c.Server.QueueTimeout),
			slog.Int64("max_request_body_bytes", c.Server.MaxRequestBodyBytes),
			slog.Int("max_header_bytes", c.Server.MaxHeaderBytes),
		),
		slog.Group("proxy",
			slog.Duration("dial_timeout", c.Proxy.DialTimeout),
			slog.Duration("tls_handshake_timeout", c.Proxy.TLSHandshakeTimeout),
			slog.Duration("response_header_timeout", c.Proxy.ResponseHeaderTimeout),
			slog.Duration("idle_conn_timeout", c.Proxy.IdleConnTimeout),
			slog.Int("max_idle_conns", c.Proxy.MaxIdleConns),
			slog.Int("max_idle_conns_per_host", c.Proxy.MaxIdleConnsPerHost),
		),
		slog.Any("log", c.Log),
		slog.Any("redis", c.Redis),
		slog.Group("fallback",
			slog.Int("redis_failure_threshold", c.Fallback.RedisFailureThreshold),
			slog.Duration("redis_probe_interval", c.Fallback.RedisProbeInterval),
			slog.Duration("redis_probe_max_interval", c.Fallback.RedisProbeMaxInterval),
			slog.Int("expected_replicas", c.Fallback.ExpectedReplicas),
			slog.Int("safety_percent", c.Fallback.SafetyPercent),
			slog.Duration("lease_ttl", c.Fallback.LeaseTTL),
		),
		slog.Group("pprof",
			slog.Bool("enabled", c.Pprof.Enabled),
			slog.Int("mutex_fraction", c.Pprof.MutexFraction),
			slog.Int("block_rate", c.Pprof.BlockRate),
		),
	)
}

// Load reads configuration using getenv, treating empty strings as unset defaults.
// Call LoadLookup (e.g. with os.LookupEnv) to allow explicit empty overrides such as
// GATEWAY_ADMIN_ADDR="" to disable optional listeners.
func Load(getenv func(string) string) (Config, error) {
	if getenv == nil {
		return LoadLookup(nil)
	}
	return LoadLookup(func(k string) (string, bool) {
		v := getenv(k)
		return v, v != ""
	})
}

// LoadLookup reads configuration using an os.LookupEnv-style lookup function so unset values
// receive defaults while an explicitly set empty GATEWAY_ADMIN_ADDR="" disables admin metrics.
func LoadLookup(lookup func(string) (string, bool)) (Config, error) {
	if lookup == nil {
		lookup = func(string) (string, bool) { return "", false }
	}
	getenv := func(k string) string {
		v, _ := lookup(k)
		return v
	}

	cfg := Config{
		AdminAddr:      defaultAdminAddr,
		LimiterMaxKeys: defaultLimiterMaxKeys,
		LimiterBackend: LimiterBackendLocal,
		InstanceID:     DefaultInstanceID(),
		Server: ServerConfig{
			ListenAddr:          defaultListenAddr,
			ShutdownTimeout:     defaultShutdownTimeout,
			ReadHeaderTimeout:   defaultReadHeaderTimeout,
			ReadTimeout:         defaultReadTimeout,
			WriteTimeout:        defaultWriteTimeout,
			IdleTimeout:         defaultIdleTimeout,
			RequestTimeout:      defaultRequestTimeout,
			MaxConnections:      defaultMaxConnections,
			MaxInFlight:         defaultMaxInFlight,
			QueueSize:           defaultQueueSize,
			QueueTimeout:        defaultQueueTimeout,
			MaxRequestBodyBytes: defaultMaxRequestBodyBytes,
			MaxHeaderBytes:      defaultMaxHeaderBytes,
		},
		Proxy: ProxyConfig{
			DialTimeout:           defaultUpstreamDialTimeout,
			TLSHandshakeTimeout:   defaultUpstreamTLSHandshakeTimeout,
			ResponseHeaderTimeout: defaultUpstreamRespHeaderTimeout,
			IdleConnTimeout:       defaultUpstreamIdleConnTimeout,
			MaxIdleConns:          defaultUpstreamMaxIdleConns,
			MaxIdleConnsPerHost:   defaultUpstreamMaxIdleConnsPerHost,
		},
		Log: LogConfig{
			Level:                  defaultLogLevel,
			Format:                 defaultLogFormat,
			AccessLogMode:          defaultAccessLogMode,
			AccessLogSlowThreshold: defaultAccessLogSlowThreshold,
			AccessLogSampleRate:    defaultAccessLogSampleRate,
			AccessLogMaxPerSecond:  defaultAccessLogMaxPerSecond,
		},
		Redis: RedisConfig{
			DB:           defaultRedisDB,
			KeyPrefix:    defaultRedisKeyPrefix,
			PoolSize:     10 * runtime.GOMAXPROCS(0),
			MinIdleConns: defaultRedisMinIdleConns,
			DialTimeout:  defaultRedisDialTimeout,
			ReadTimeout:  defaultRedisReadTimeout,
			WriteTimeout: defaultRedisWriteTimeout,
			PoolTimeout:  defaultRedisPoolTimeout,
			OpTimeout:    defaultRedisOpTimeout,
		},
		Fallback: FallbackConfig{
			RedisFailureThreshold: defaultRedisFailureThreshold,
			RedisProbeInterval:    defaultRedisProbeInterval,
			RedisProbeMaxInterval: defaultRedisProbeMaxInterval,
			ExpectedReplicas:      defaultExpectedReplicas,
			SafetyPercent:         defaultFallbackSafetyPercent,
			LeaseTTL:              defaultLeaseTTL,
		},
	}

	var errs []error

	if v := getenv(envListenAddr); v != "" {
		cfg.Server.ListenAddr = v
	}
	listenErr := validateHostPort(envListenAddr, cfg.Server.ListenAddr)
	if listenErr != nil {
		errs = append(errs, listenErr)
	}

	if v, ok := lookup(envAdminAddr); ok {
		cfg.AdminAddr = strings.TrimSpace(v)
	}
	if cfg.AdminAddr != "" {
		adminErr := validateHostPort(envAdminAddr, cfg.AdminAddr)
		if adminErr != nil {
			errs = append(errs, adminErr)
		} else if listenErr == nil {
			if err := validateAdminListenConflict(cfg.Server.ListenAddr, cfg.AdminAddr); err != nil {
				errs = append(errs, err)
			}
		}
	}

	cfg.RoutesFile = getenv(envRoutesFile)
	if strings.TrimSpace(cfg.RoutesFile) == "" {
		errs = append(errs, fmt.Errorf("%s=%q: routes file path is required", envRoutesFile, cfg.RoutesFile))
	}

	if v := getenv(envTrustedProxies); v != "" {
		cidrs, err := clientip.ParseTrustedCIDRs(v)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s=%q: %w", envTrustedProxies, v, err))
		} else {
			cfg.TrustedProxies = cidrs
		}
	}

	loadPositiveInt(getenv, envLimiterMaxKeys, &cfg.LimiterMaxKeys, &errs)

	if v := getenv(envLimiterBackend); v != "" {
		cfg.LimiterBackend = v
	}
	switch cfg.LimiterBackend {
	case LimiterBackendLocal, LimiterBackendRedis:
	default:
		errs = append(errs, fmt.Errorf("%s=%q: must be one of %s, %s", envLimiterBackend, cfg.LimiterBackend, LimiterBackendLocal, LimiterBackendRedis))
	}

	if v := getenv(envInstanceID); v != "" {
		if !instanceIDRegexp.MatchString(v) {
			errs = append(errs, fmt.Errorf("%s=%q: must match ^[A-Za-z0-9._-]{1,64}$", envInstanceID, v))
		} else {
			cfg.InstanceID = v
		}
	}

	loadDuration(getenv, envShutdownTimeout, &cfg.Server.ShutdownTimeout, &errs)
	loadDuration(getenv, envReadHeaderTimeout, &cfg.Server.ReadHeaderTimeout, &errs)
	loadDuration(getenv, envReadTimeout, &cfg.Server.ReadTimeout, &errs)
	writeTimeoutOK := loadDuration(getenv, envWriteTimeout, &cfg.Server.WriteTimeout, &errs)
	loadDuration(getenv, envIdleTimeout, &cfg.Server.IdleTimeout, &errs)
	requestTimeoutOK := loadDuration(getenv, envRequestTimeout, &cfg.Server.RequestTimeout, &errs)

	// WriteTimeout must exceed RequestTimeout so the HTTP server stays open long enough
	// to transmit a 504 Gateway Timeout JSON response after the proxy request deadline expires.
	if writeTimeoutOK && requestTimeoutOK && cfg.Server.WriteTimeout <= cfg.Server.RequestTimeout {
		errs = append(errs, fmt.Errorf(
			"%s=%s must be greater than %s=%s",
			envWriteTimeout, cfg.Server.WriteTimeout,
			envRequestTimeout, cfg.Server.RequestTimeout,
		))
	}

	loadNonNegativeInt(getenv, envMaxConnections, &cfg.Server.MaxConnections, &errs)
	loadNonNegativeInt(getenv, envMaxInFlight, &cfg.Server.MaxInFlight, &errs)
	queueSizeOK := loadNonNegativeInt(getenv, envQueueSize, &cfg.Server.QueueSize, &errs)
	queueTimeoutOK := loadNonNegativeDuration(getenv, envQueueTimeout, &cfg.Server.QueueTimeout, &errs)
	if queueSizeOK && queueTimeoutOK && cfg.Server.QueueSize > 0 && cfg.Server.QueueTimeout <= 0 {
		errs = append(errs, fmt.Errorf(
			"%s=%s must be greater than 0 when %s=%d > 0",
			envQueueTimeout, cfg.Server.QueueTimeout,
			envQueueSize, cfg.Server.QueueSize,
		))
	}
	loadNonNegativeInt64(getenv, envMaxRequestBodyBytes, &cfg.Server.MaxRequestBodyBytes, &errs)
	loadPositiveInt(getenv, envMaxHeaderBytes, &cfg.Server.MaxHeaderBytes, &errs)

	loadDuration(getenv, envUpstreamDialTimeout, &cfg.Proxy.DialTimeout, &errs)
	loadDuration(getenv, envUpstreamTLSHandshakeTimeout, &cfg.Proxy.TLSHandshakeTimeout, &errs)
	loadDuration(getenv, envUpstreamRespHeaderTimeout, &cfg.Proxy.ResponseHeaderTimeout, &errs)
	loadDuration(getenv, envUpstreamIdleConnTimeout, &cfg.Proxy.IdleConnTimeout, &errs)

	loadPositiveInt(getenv, envUpstreamMaxIdleConns, &cfg.Proxy.MaxIdleConns, &errs)
	loadPositiveInt(getenv, envUpstreamMaxIdleConnsPerHost, &cfg.Proxy.MaxIdleConnsPerHost, &errs)

	if v := getenv(envLogLevel); v != "" {
		cfg.Log.Level = v
	}
	if !isValidLogLevel(cfg.Log.Level) {
		errs = append(errs, fmt.Errorf("%s=%q: must be one of debug, info, warn, error", envLogLevel, cfg.Log.Level))
	}

	if v := getenv(envLogFormat); v != "" {
		cfg.Log.Format = v
	}
	if !isValidLogFormat(cfg.Log.Format) {
		errs = append(errs, fmt.Errorf("%s=%q: must be one of json, text", envLogFormat, cfg.Log.Format))
	}

	if v := getenv(envAccessLogMode); v != "" {
		cfg.Log.AccessLogMode = v
	}
	if !isValidAccessLogMode(cfg.Log.AccessLogMode) {
		errs = append(errs, fmt.Errorf("%s=%q: must be one of all, errors_and_slow, off", envAccessLogMode, cfg.Log.AccessLogMode))
	}

	loadDuration(getenv, envAccessLogSlowThreshold, &cfg.Log.AccessLogSlowThreshold, &errs)

	if v := getenv(envAccessLogSampleRate); v != "" {
		rate, err := strconv.ParseFloat(v, 64)
		if err != nil || math.IsNaN(rate) || math.IsInf(rate, 0) {
			errs = append(errs, fmt.Errorf("%s=%q: must be a finite float in [0, 1]", envAccessLogSampleRate, v))
		} else if rate < 0 || rate > 1 {
			errs = append(errs, fmt.Errorf("%s=%q: sample rate must be in [0, 1]", envAccessLogSampleRate, v))
		} else {
			cfg.Log.AccessLogSampleRate = rate
		}
	}

	loadNonNegativeInt(getenv, envAccessLogMaxPerSecond, &cfg.Log.AccessLogMaxPerSecond, &errs)

	// Redis settings (validated even when Addr is empty so misconfigured defaults/overrides fail early).
	cfg.Redis.Addr = getenv(envRedisAddr)
	if cfg.Redis.Addr != "" {
		if err := validateHostPort(envRedisAddr, cfg.Redis.Addr); err != nil {
			errs = append(errs, err)
		}
	}
	cfg.Redis.Password = getenv(envRedisPassword)

	loadBoundedInt(getenv, envRedisDB, 0, 15, &cfg.Redis.DB, &errs)

	if v := getenv(envRedisKeyPrefix); v != "" {
		cfg.Redis.KeyPrefix = v
	}
	if !redisKeyPrefixRegexp.MatchString(cfg.Redis.KeyPrefix) {
		errs = append(errs, fmt.Errorf("%s=%q: must match ^[a-z0-9][a-z0-9_-]{0,31}$", envRedisKeyPrefix, cfg.Redis.KeyPrefix))
	}

	poolSizeOK := loadPositiveInt(getenv, envRedisPoolSize, &cfg.Redis.PoolSize, &errs)
	minIdleOK := loadBoundedInt(getenv, envRedisMinIdleConns, 0, 1_000_000, &cfg.Redis.MinIdleConns, &errs)
	if poolSizeOK && minIdleOK && cfg.Redis.MinIdleConns > cfg.Redis.PoolSize {
		errs = append(errs, fmt.Errorf(
			"%s=%d must be <= %s=%d",
			envRedisMinIdleConns, cfg.Redis.MinIdleConns,
			envRedisPoolSize, cfg.Redis.PoolSize,
		))
	}

	loadDuration(getenv, envRedisDialTimeout, &cfg.Redis.DialTimeout, &errs)
	loadDuration(getenv, envRedisReadTimeout, &cfg.Redis.ReadTimeout, &errs)
	loadDuration(getenv, envRedisWriteTimeout, &cfg.Redis.WriteTimeout, &errs)
	loadDuration(getenv, envRedisPoolTimeout, &cfg.Redis.PoolTimeout, &errs)
	loadDuration(getenv, envRedisOpTimeout, &cfg.Redis.OpTimeout, &errs)

	if v := getenv(envRedisRequireOnStart); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s=%q: invalid boolean: %w", envRedisRequireOnStart, v, err))
		} else {
			cfg.Redis.RequireOnStart = b
		}
	}

	if cfg.LimiterBackend == LimiterBackendRedis && strings.TrimSpace(cfg.Redis.Addr) == "" {
		errs = append(errs, fmt.Errorf("%s=%q requires %s to be set", envLimiterBackend, cfg.LimiterBackend, envRedisAddr))
	}

	loadPositiveInt(getenv, envRedisFailureThreshold, &cfg.Fallback.RedisFailureThreshold, &errs)
	probeBaseOK := loadDuration(getenv, envRedisProbeInterval, &cfg.Fallback.RedisProbeInterval, &errs)
	probeMaxOK := loadDuration(getenv, envRedisProbeMaxInterval, &cfg.Fallback.RedisProbeMaxInterval, &errs)
	if probeBaseOK && probeMaxOK && cfg.Fallback.RedisProbeMaxInterval < cfg.Fallback.RedisProbeInterval {
		errs = append(errs, fmt.Errorf(
			"%s=%s must be >= %s=%s",
			envRedisProbeMaxInterval, cfg.Fallback.RedisProbeMaxInterval,
			envRedisProbeInterval, cfg.Fallback.RedisProbeInterval,
		))
	}
	loadBoundedInt(getenv, envExpectedReplicas, 0, 1_000_000, &cfg.Fallback.ExpectedReplicas, &errs)
	loadBoundedInt(getenv, envFallbackSafetyPercent, 1, 100, &cfg.Fallback.SafetyPercent, &errs)
	loadDuration(getenv, envLeaseTTL, &cfg.Fallback.LeaseTTL, &errs)

	if v := getenv(envPprofEnabled); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s=%q: invalid boolean: %w", envPprofEnabled, v, err))
		} else {
			cfg.Pprof.Enabled = b
		}
	}
	loadNonNegativeInt(getenv, envPprofMutexFraction, &cfg.Pprof.MutexFraction, &errs)
	loadNonNegativeInt(getenv, envPprofBlockRate, &cfg.Pprof.BlockRate, &errs)
	if cfg.Pprof.Enabled && cfg.AdminAddr == "" {
		errs = append(errs, fmt.Errorf("%s=true requires %s to be non-empty", envPprofEnabled, envAdminAddr))
	}

	if len(errs) > 0 {
		return Config{}, errors.Join(errs...)
	}

	return cfg, nil
}

func loadDuration(getenv func(string) string, envName string, target *time.Duration, errs *[]error) bool {
	v := getenv(envName)
	if v == "" {
		return true
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		*errs = append(*errs, fmt.Errorf("%s=%q: invalid duration: %w", envName, v, err))
		return false
	}
	if d <= 0 {
		*errs = append(*errs, fmt.Errorf("%s=%q: duration must be greater than 0", envName, v))
		return false
	}
	*target = d
	return true
}

func loadNonNegativeDuration(getenv func(string) string, envName string, target *time.Duration, errs *[]error) bool {
	v := getenv(envName)
	if v == "" {
		return true
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		*errs = append(*errs, fmt.Errorf("%s=%q: invalid duration: %w", envName, v, err))
		return false
	}
	if d < 0 {
		*errs = append(*errs, fmt.Errorf("%s=%q: duration must be >= 0", envName, v))
		return false
	}
	*target = d
	return true
}

func loadPositiveInt(getenv func(string) string, envName string, target *int, errs *[]error) bool {
	v := getenv(envName)
	if v == "" {
		return true
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		*errs = append(*errs, fmt.Errorf("%s=%q: invalid integer: %w", envName, v, err))
		return false
	}
	if n <= 0 {
		*errs = append(*errs, fmt.Errorf("%s=%q: value must be greater than 0", envName, v))
		return false
	}
	*target = n
	return true
}

func loadNonNegativeInt(getenv func(string) string, envName string, target *int, errs *[]error) bool {
	v := getenv(envName)
	if v == "" {
		return true
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		*errs = append(*errs, fmt.Errorf("%s=%q: invalid integer: %w", envName, v, err))
		return false
	}
	if n < 0 {
		*errs = append(*errs, fmt.Errorf("%s=%q: value must be >= 0", envName, v))
		return false
	}
	*target = n
	return true
}

func loadNonNegativeInt64(getenv func(string) string, envName string, target *int64, errs *[]error) bool {
	v := getenv(envName)
	if v == "" {
		return true
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		*errs = append(*errs, fmt.Errorf("%s=%q: invalid integer: %w", envName, v, err))
		return false
	}
	if n < 0 {
		*errs = append(*errs, fmt.Errorf("%s=%q: value must be >= 0", envName, v))
		return false
	}
	*target = n
	return true
}

func loadBoundedInt(getenv func(string) string, envName string, minVal, maxVal int, target *int, errs *[]error) bool {
	v := getenv(envName)
	if v == "" {
		return true
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		*errs = append(*errs, fmt.Errorf("%s=%q: invalid integer: %w", envName, v, err))
		return false
	}
	if n < minVal || n > maxVal {
		*errs = append(*errs, fmt.Errorf("%s=%q: value must be between %d and %d", envName, v, minVal, maxVal))
		return false
	}
	*target = n
	return true
}

func validateHostPort(envName, addr string) error {
	_, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("%s=%q: invalid address: %w", envName, addr, err)
	}

	// ParseUint with base 10 and 16-bit width enforces digits-only in [0, 65535]
	// and rejects signs like "+80" that strconv.Atoi would accept.
	if _, err := strconv.ParseUint(portStr, 10, 16); err != nil {
		return fmt.Errorf("%s=%q: port %q must be a numeric value in 0-65535: %w", envName, addr, portStr, err)
	}

	return nil
}

func validateAdminListenConflict(listenAddr, adminAddr string) error {
	lHost, lPort, err1 := net.SplitHostPort(listenAddr)
	aHost, aPort, err2 := net.SplitHostPort(adminAddr)
	if err1 != nil || err2 != nil {
		return nil
	}
	if lPort == "0" || aPort == "0" || lPort != aPort {
		return nil
	}
	if isWildcardOrEmptyHost(lHost) || isWildcardOrEmptyHost(aHost) || strings.EqualFold(lHost, aHost) {
		return fmt.Errorf("%s=%q conflicts with %s=%q on port %s", envAdminAddr, adminAddr, envListenAddr, listenAddr, aPort)
	}
	return nil
}

func isWildcardOrEmptyHost(host string) bool {
	return host == "" || host == "0.0.0.0" || host == "::"
}

func isValidLogLevel(level string) bool {
	switch level {
	case "debug", "info", "warn", "error":
		return true
	default:
		return false
	}
}

func isValidLogFormat(format string) bool {
	switch format {
	case "json", "text":
		return true
	default:
		return false
	}
}

func isValidAccessLogMode(mode string) bool {
	switch mode {
	case AccessLogModeAll, AccessLogModeErrorsAndSlow, AccessLogModeOff:
		return true
	default:
		return false
	}
}
