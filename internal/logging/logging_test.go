package logging_test

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/logging"
)

func TestNewJSONOutputAndFiltering(t *testing.T) {
	tests := []struct {
		name           string
		level          string
		expectDebug    bool
		expectInfo     bool
		expectWarn     bool
		expectErrorLog bool
	}{
		{
			name:           "debug level logs everything",
			level:          "debug",
			expectDebug:    true,
			expectInfo:     true,
			expectWarn:     true,
			expectErrorLog: true,
		},
		{
			name:           "info level suppresses debug",
			level:          "info",
			expectDebug:    false,
			expectInfo:     true,
			expectWarn:     true,
			expectErrorLog: true,
		},
		{
			name:           "warn level suppresses debug and info",
			level:          "warn",
			expectDebug:    false,
			expectInfo:     false,
			expectWarn:     true,
			expectErrorLog: true,
		},
		{
			name:           "error level suppresses debug info and warn",
			level:          "error",
			expectDebug:    false,
			expectInfo:     false,
			expectWarn:     false,
			expectErrorLog: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			logger, err := logging.New(config.LogConfig{
				Level:  tc.level,
				Format: "json",
			}, &buf)
			if err != nil {
				t.Fatalf("New() unexpected error: %v", err)
			}

			logger.Debug("debug-msg")
			logger.Info("info-msg")
			logger.Warn("warn-msg")
			logger.Error("error-msg")

			lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
			seen := make(map[string]string)
			for _, line := range lines {
				if line == "" {
					continue
				}
				var entry map[string]any
				if err := json.Unmarshal([]byte(line), &entry); err != nil {
					t.Fatalf("log line %q is not valid JSON: %v", line, err)
				}
				msg, ok := entry["msg"].(string)
				if !ok || msg == "" {
					t.Fatalf("log line %q missing string msg field", line)
				}
				lvl, ok := entry["level"].(string)
				if !ok || lvl == "" {
					t.Fatalf("log line %q missing string level field", line)
				}
				seen[msg] = lvl
			}

			assertPresent(t, seen, "debug-msg", tc.expectDebug)
			assertPresent(t, seen, "info-msg", tc.expectInfo)
			assertPresent(t, seen, "warn-msg", tc.expectWarn)
			assertPresent(t, seen, "error-msg", tc.expectErrorLog)
		})
	}
}

func TestNewTextFormat(t *testing.T) {
	var buf bytes.Buffer
	logger, err := logging.New(config.LogConfig{
		Level:  "info",
		Format: "text",
	}, &buf)
	if err != nil {
		t.Fatalf("New() unexpected error: %v", err)
	}

	logger.Info("hello", "key", "value")
	out := buf.String()
	if !strings.Contains(out, "level=INFO") || !strings.Contains(out, "msg=hello") {
		t.Fatalf("unexpected text log output: %q", out)
	}
}

func TestNewInvalidInputs(t *testing.T) {
	tests := []struct {
		name string
		cfg  config.LogConfig
		nilW bool
	}{
		{
			name: "invalid level",
			cfg:  config.LogConfig{Level: "verbose", Format: "json"},
		},
		{
			name: "invalid format",
			cfg:  config.LogConfig{Level: "info", Format: "xml"},
		},
		{
			name: "nil writer",
			cfg:  config.LogConfig{Level: "info", Format: "json"},
			nilW: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if tc.nilW {
				_, err := logging.New(tc.cfg, nil)
				if err == nil {
					t.Fatal("New() expected error for nil writer, got nil")
				}
				return
			}
			_, err := logging.New(tc.cfg, &buf)
			if err == nil {
				t.Fatalf("New(%+v) expected error, got nil", tc.cfg)
			}
		})
	}
}

func assertPresent(t *testing.T, seen map[string]string, key string, want bool) {
	t.Helper()
	_, ok := seen[key]
	if ok != want {
		t.Errorf("message %q presence = %v, want %v", key, ok, want)
	}
}
