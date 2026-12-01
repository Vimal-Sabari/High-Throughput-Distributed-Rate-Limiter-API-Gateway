// Package config loads and validates gateway configuration from environment variables.
package config

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"time"
)

const (
	envListenAddr      = "GATEWAY_LISTEN_ADDR"
	envLogLevel        = "GATEWAY_LOG_LEVEL"
	envLogFormat       = "GATEWAY_LOG_FORMAT"
	envShutdownTimeout = "GATEWAY_SHUTDOWN_TIMEOUT"

	defaultListenAddr      = ":8080"
	defaultLogLevel        = "info"
	defaultLogFormat       = "json"
	defaultShutdownTimeout = 15 * time.Second
)

// ServerConfig holds settings for the gateway server lifecycle.
type ServerConfig struct {
	ListenAddr      string
	ShutdownTimeout time.Duration
}

// LogConfig holds settings for structured logging.
type LogConfig struct {
	Level  string
	Format string
}

// Config holds the complete validated configuration for the gateway.
type Config struct {
	Server ServerConfig
	Log    LogConfig
}

// Load reads configuration using getenv, applies defaults, and validates every field.
// getenv is injected rather than calling os.Getenv directly so tests stay isolated and parallel-safe.
func Load(getenv func(string) string) (Config, error) {
	if getenv == nil {
		getenv = func(string) string { return "" }
	}

	cfg := Config{
		Server: ServerConfig{
			ListenAddr:      defaultListenAddr,
			ShutdownTimeout: defaultShutdownTimeout,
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

	if v := getenv(envShutdownTimeout); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s=%q: invalid duration: %w", envShutdownTimeout, v, err))
		} else if d <= 0 {
			errs = append(errs, fmt.Errorf("%s=%q: duration must be greater than 0", envShutdownTimeout, v))
		} else {
			cfg.Server.ShutdownTimeout = d
		}
	}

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
