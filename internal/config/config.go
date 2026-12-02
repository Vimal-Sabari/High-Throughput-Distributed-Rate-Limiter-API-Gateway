// Package config loads and validates gateway configuration from environment variables and route files.
package config

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/clientip"
)

const (
	envListenAddr                  = "GATEWAY_LISTEN_ADDR"
	envRoutesFile                  = "GATEWAY_ROUTES_FILE"
	envTrustedProxies              = "GATEWAY_TRUSTED_PROXIES"
	envLimiterMaxKeys              = "GATEWAY_LIMITER_MAX_KEYS"
	envShutdownTimeout             = "GATEWAY_SHUTDOWN_TIMEOUT"
	envReadHeaderTimeout           = "GATEWAY_READ_HEADER_TIMEOUT"
	envReadTimeout                 = "GATEWAY_READ_TIMEOUT"
	envWriteTimeout                = "GATEWAY_WRITE_TIMEOUT"
	envIdleTimeout                 = "GATEWAY_IDLE_TIMEOUT"
	envRequestTimeout              = "GATEWAY_REQUEST_TIMEOUT"
	envLogLevel                    = "GATEWAY_LOG_LEVEL"
	envLogFormat                   = "GATEWAY_LOG_FORMAT"
	envUpstreamDialTimeout         = "GATEWAY_UPSTREAM_DIAL_TIMEOUT"
	envUpstreamTLSHandshakeTimeout = "GATEWAY_UPSTREAM_TLS_HANDSHAKE_TIMEOUT"
	envUpstreamRespHeaderTimeout   = "GATEWAY_UPSTREAM_RESPONSE_HEADER_TIMEOUT"
	envUpstreamIdleConnTimeout     = "GATEWAY_UPSTREAM_IDLE_CONN_TIMEOUT"
	envUpstreamMaxIdleConns        = "GATEWAY_UPSTREAM_MAX_IDLE_CONNS"
	envUpstreamMaxIdleConnsPerHost = "GATEWAY_UPSTREAM_MAX_IDLE_CONNS_PER_HOST"

	defaultListenAddr                  = ":8080"
	defaultLimiterMaxKeys              = 100_000
	defaultShutdownTimeout             = 15 * time.Second
	defaultReadHeaderTimeout           = 5 * time.Second
	defaultReadTimeout                 = 30 * time.Second
	defaultWriteTimeout                = 60 * time.Second
	defaultIdleTimeout                 = 120 * time.Second
	defaultRequestTimeout              = 30 * time.Second
	defaultLogLevel                    = "info"
	defaultLogFormat                   = "json"
	defaultUpstreamDialTimeout         = 2 * time.Second
	defaultUpstreamTLSHandshakeTimeout = 5 * time.Second
	defaultUpstreamRespHeaderTimeout   = 10 * time.Second
	defaultUpstreamIdleConnTimeout     = 90 * time.Second
	defaultUpstreamMaxIdleConns        = 512
	defaultUpstreamMaxIdleConnsPerHost = 128
)

// ServerConfig holds HTTP server and request lifecycle timeout settings.
type ServerConfig struct {
	ListenAddr        string
	ShutdownTimeout   time.Duration
	ReadHeaderTimeout time.Duration
	ReadTimeout       time.Duration
	WriteTimeout      time.Duration
	IdleTimeout       time.Duration
	RequestTimeout    time.Duration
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

// LogConfig holds settings for structured logging.
type LogConfig struct {
	Level  string
	Format string
}

// Config holds the complete validated configuration for the gateway.
type Config struct {
	RoutesFile     string
	TrustedProxies []netip.Prefix
	LimiterMaxKeys int
	Server         ServerConfig
	Proxy          ProxyConfig
	Log            LogConfig
}

// Load reads configuration using getenv, applies defaults, and validates every field.
// getenv is injected rather than calling os.Getenv directly so tests stay isolated and parallel-safe.
func Load(getenv func(string) string) (Config, error) {
	if getenv == nil {
		getenv = func(string) string { return "" }
	}

	cfg := Config{
		LimiterMaxKeys: defaultLimiterMaxKeys,
		Server: ServerConfig{
			ListenAddr:        defaultListenAddr,
			ShutdownTimeout:   defaultShutdownTimeout,
			ReadHeaderTimeout: defaultReadHeaderTimeout,
			ReadTimeout:       defaultReadTimeout,
			WriteTimeout:      defaultWriteTimeout,
			IdleTimeout:       defaultIdleTimeout,
			RequestTimeout:    defaultRequestTimeout,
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
			Level:  defaultLogLevel,
			Format: defaultLogFormat,
		},
	}

	var errs []error

	if v := getenv(envListenAddr); v != "" {
		cfg.Server.ListenAddr = v
	}
	if err := validateListenAddr(cfg.Server.ListenAddr); err != nil {
		errs = append(errs, err)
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

func loadPositiveInt(getenv func(string) string, envName string, target *int, errs *[]error) {
	v := getenv(envName)
	if v == "" {
		return
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		*errs = append(*errs, fmt.Errorf("%s=%q: invalid integer: %w", envName, v, err))
		return
	}
	if n <= 0 {
		*errs = append(*errs, fmt.Errorf("%s=%q: value must be greater than 0", envName, v))
		return
	}
	*target = n
}

func validateListenAddr(addr string) error {
	_, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("%s=%q: invalid listen address: %w", envListenAddr, addr, err)
	}

	// ParseUint with base 10 and 16-bit width enforces digits-only in [0, 65535]
	// and rejects signs like "+80" that strconv.Atoi would accept.
	if _, err := strconv.ParseUint(portStr, 10, 16); err != nil {
		return fmt.Errorf("%s=%q: port %q must be a numeric value in 0-65535: %w", envListenAddr, addr, portStr, err)
	}

	return nil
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
