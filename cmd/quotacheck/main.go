// Command quotacheck runs a closed-loop load test against one or more gateway replicas,
// prints a human-readable summary and JSON report, and exits non-zero on verdict FAIL.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/quotacheck"
)

func main() {
	os.Exit(run())
}

func run() int {
	var (
		targetsRaw  string
		path        string
		apiKeyFlag  string
		algo        string
		burst       int
		rate        int
		per         time.Duration
		limit       int
		window      time.Duration
		duration    time.Duration
		concurrency int
		allowOther  bool
		randomPick  bool
	)

	flag.StringVar(&targetsRaw, "targets", "", "Comma-separated list of gateway base URLs")
	flag.StringVar(&path, "path", "/", "Request path to send")
	flag.StringVar(&apiKeyFlag, "api-key", "", "Optional X-API-Key (falls back to QUOTACHECK_API_KEY env var; never printed)")
	flag.StringVar(&algo, "algo", quotacheck.AlgoTokenBucket, "Rate limit algorithm: tb or swl")
	flag.IntVar(&burst, "burst", 20, "Token bucket burst capacity")
	flag.IntVar(&rate, "rate", 50, "Token bucket refill rate")
	flag.DurationVar(&per, "per", time.Second, "Token bucket refill period")
	flag.IntVar(&limit, "limit", 100, "Sliding window request limit")
	flag.DurationVar(&window, "window", time.Second, "Sliding window duration")
	flag.DurationVar(&duration, "duration", 5*time.Second, "Test duration")
	flag.IntVar(&concurrency, "concurrency", 16, "Number of closed-loop worker goroutines")
	flag.BoolVar(&allowOther, "allow-other", false, "Do not fail verdict on non-200/429 responses")
	flag.BoolVar(&randomPick, "random", false, "Pick target replicas randomly instead of round-robin")
	flag.Parse()

	var targets []string
	for _, part := range strings.Split(targetsRaw, ",") {
		p := strings.TrimSpace(part)
		if p != "" {
			targets = append(targets, p)
		}
	}

	apiKey := apiKeyFlag
	if apiKey == "" {
		apiKey = os.Getenv("QUOTACHECK_API_KEY")
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	report, err := quotacheck.Run(ctx, quotacheck.Config{
		Targets:     targets,
		Path:        path,
		APIKey:      apiKey,
		Algo:        algo,
		Burst:       burst,
		Rate:        rate,
		Per:         per,
		Limit:       limit,
		Window:      window,
		Duration:    duration,
		Concurrency: concurrency,
		AllowOther:  allowOther,
		RandomPick:  randomPick,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "quotacheck error: %v\n", err)
		return 2
	}

	fmt.Printf(
		"verdict=%s algo=%s targets=%d offered=%d admitted=%d denied=%d other=%d span=%s bound=%d min_expected=%d\n",
		report.Verdict, report.Algo, len(report.Targets),
		report.Offered, report.Admitted, report.Denied, report.Other,
		report.Span, report.Bound, report.MinExpected,
	)

	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(report); err != nil {
		fmt.Fprintf(os.Stderr, "quotacheck json encode error: %v\n", err)
		return 2
	}

	if report.Verdict != "PASS" {
		return 1
	}
	return 0
}
