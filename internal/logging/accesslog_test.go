package logging_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/logging"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/reqinfo"
)

func TestContextHelpers(t *testing.T) {
	var buf bytes.Buffer
	base, err := logging.New(config.LogConfig{Level: "info", Format: "json"}, &buf)
	if err != nil {
		t.Fatalf("logging.New() error: %v", err)
	}
	base = base.With(slog.String("instance", "gw-1"))

	if logging.HasContext(context.Background()) {
		t.Fatal("expected HasContext=false on empty context")
	}

	// Falls back to passed fallback logger when absent.
	logging.FromContext(context.Background(), base).Info("fallback")
	if !strings.Contains(buf.String(), `"instance":"gw-1"`) {
		t.Fatalf("expected fallback logger output, got: %s", buf.String())
	}

	// Nil fallback on empty context safely yields discard logger without panic.
	logging.FromContext(nil).Info("discard")

	buf.Reset()
	reqLogger := base.With(slog.String("request_id", "req-abc"))
	ctx := logging.NewContext(context.Background(), reqLogger)
	if !logging.HasContext(ctx) {
		t.Fatal("expected HasContext=true after NewContext")
	}

	var otherBuf bytes.Buffer
	other, _ := logging.New(config.LogConfig{Level: "info", Format: "json"}, &otherBuf)
	logging.FromContext(ctx, other).Info("scoped")

	var entry map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &entry); err != nil {
		t.Fatalf("invalid json: %v", err)
	}
	if entry["instance"] != "gw-1" || entry["request_id"] != "req-abc" {
		t.Fatalf("expected instance=gw-1 and request_id=req-abc, got %v", entry)
	}
	if otherBuf.Len() != 0 {
		t.Fatalf("expected context logger to override fallback, fallback got %q", otherBuf.String())
	}

	// Verify lazy context attaches request_id + base attributes only when FromContext runs.
	buf.Reset()
	lazyCtx := logging.NewLazyContext(context.Background(), base, "lazy-req-456")
	if !logging.HasContext(lazyCtx) {
		t.Fatal("expected HasContext=true after NewLazyContext")
	}
	logging.FromContext(lazyCtx, other).Warn("lazy-scoped")
	entry = nil
	if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &entry); err != nil {
		t.Fatalf("invalid json from lazy context: %v", err)
	}
	if entry["instance"] != "gw-1" || entry["request_id"] != "lazy-req-456" {
		t.Fatalf("expected instance=gw-1 and request_id=lazy-req-456, got %v", entry)
	}
}

func TestCleanAndTruncatePath(t *testing.T) {
	if got := logging.CleanPath(""); got != "/" {
		t.Errorf("CleanPath(\"\") = %q, want /", got)
	}
	if got := logging.CleanPath("/api/../admin/users"); got != "/admin/users" {
		t.Errorf("CleanPath = %q, want /admin/users", got)
	}
	if got := logging.CleanPath("/api/\nforged\r\tpath"); got != "/api/forgedpath" {
		t.Errorf("CleanPath control strip = %q, want /api/forgedpath", got)
	}

	short, trunc := logging.TruncatePath("/api/v1", 512)
	if trunc || short != "/api/v1" {
		t.Fatalf("short TruncatePath = (%q, %v), want (/api/v1, false)", short, trunc)
	}

	// Build a multi-byte string crossing the 512-byte boundary ("/" + 180 3-byte runes = 541 bytes).
	long := "/" + strings.Repeat("\u20ac", 180)
	cut, trunc := logging.TruncatePath(long, logging.MaxAccessLogPathBytes)
	if !trunc {
		t.Fatal("expected truncated=true for 541-byte path")
	}
	if len(cut) > logging.MaxAccessLogPathBytes {
		t.Fatalf("truncated byte length = %d, want <= %d", len(cut), logging.MaxAccessLogPathBytes)
	}
	if !utf8.ValidString(cut) {
		t.Fatal("truncated path is not valid UTF-8")
	}
}

func TestShouldSampleDeterministic(t *testing.T) {
	for i := 0; i < 100; i++ {
		id := fmt.Sprintf("req-%04d", i)
		if logging.ShouldSample(id, 0) {
			t.Fatalf("rate=0 should never sample (%s)", id)
		}
		if !logging.ShouldSample(id, 1) {
			t.Fatalf("rate=1 should always sample (%s)", id)
		}
	}

	const n = 2000
	var sampled int
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("trace-%08x", i)
		first := logging.ShouldSample(id, 0.5)
		second := logging.ShouldSample(id, 0.5)
		if first != second {
			t.Fatalf("ShouldSample non-deterministic for %s", id)
		}
		if first {
			sampled++
		}
	}
	ratio := float64(sampled) / float64(n)
	if ratio < 0.45 || ratio > 0.55 {
		t.Fatalf("50%% sample rate produced %d/%d (%.3f), expected within [0.45, 0.55]", sampled, n, ratio)
	}
}

func TestErrorLogLimiterPerOutcome(t *testing.T) {
	lim := logging.NewErrorLogLimiter(50)
	now := time.Unix(1700000000, 0)

	emitted := 0
	for i := 0; i < 1000; i++ {
		emit, sup := lim.Allow(reqinfo.OutcomeRateLimited, now.Add(time.Duration(i)*100*time.Microsecond))
		if emit {
			emitted++
			if sup != 0 {
				t.Fatalf("unexpected suppressed=%d on initial window emit %d", sup, i)
			}
		}
	}
	if emitted != 50 {
		t.Fatalf("emitted = %d, want 50", emitted)
	}
	if got := lim.Suppressed(reqinfo.OutcomeRateLimited); got != 950 {
		t.Fatalf("Suppressed(rate_limited) = %d, want 950", got)
	}

	// Independent outcome bucket is unaffected while rate_limited is saturated.
	if emit, sup := lim.Allow(reqinfo.OutcomeUpstreamError, now.Add(500*time.Millisecond)); !emit || sup != 0 {
		t.Fatalf("Allow(upstream_error) = (%v, %d), want (true, 0)", emit, sup)
	}

	// After 1 second elapses, next emitted line reports 950 suppressed lines and resets counter.
	emit, sup := lim.Allow(reqinfo.OutcomeRateLimited, now.Add(1100*time.Millisecond))
	if !emit || sup != 950 {
		t.Fatalf("post-window Allow(rate_limited) = (%v, %d), want (true, 950)", emit, sup)
	}
	if got := lim.Suppressed(reqinfo.OutcomeRateLimited); got != 0 {
		t.Fatalf("Suppressed after flush = %d, want 0", got)
	}

	// maxPerSecond == 0 disables capping completely.
	uncapped := logging.NewErrorLogLimiter(0)
	for i := 0; i < 200; i++ {
		if emit, sup := uncapped.Allow(reqinfo.OutcomeRateLimited, now); !emit || sup != 0 {
			t.Fatalf("uncapped Allow at %d = (%v, %d), want (true, 0)", i, emit, sup)
		}
	}
}
