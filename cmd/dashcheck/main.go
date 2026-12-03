// Command dashcheck validates Grafana dashboards and Prometheus alerts statically against
// the gateway metric registry, and optionally evaluates all queries against live Prometheus.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/dashcheck"
)

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	fs := flag.NewFlagSet("dashcheck", flag.ContinueOnError)
	dashDir := fs.String("dashboards", "deployments/grafana/dashboards", "Directory containing Grafana dashboard JSON files")
	alertsFile := fs.String("alerts", "deployments/prometheus/alerts.yml", "Path to Prometheus alerts YAML file (empty to skip)")
	opsDoc := fs.String("ops-doc", "docs/OPERATIONS.md", "Path to OPERATIONS.md runbook to verify alert anchors (empty to skip)")
	liveURL := fs.String("live", "", "Prometheus base URL (e.g. http://127.0.0.1:9090) for live /api/v1/query evaluation")
	timeout := fs.Duration("timeout", 10*time.Second, "Timeout for live Prometheus evaluation")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	cat, err := dashcheck.DefaultCatalog()
	if err != nil {
		fmt.Fprintf(os.Stderr, "dashcheck static catalog error: %v\n", err)
		return 1
	}

	if err := dashcheck.ValidateStatic(*dashDir, *alertsFile, *opsDoc, cat); err != nil {
		fmt.Fprintf(os.Stderr, "dashcheck static validation failed:\n%v\n", err)
		return 1
	}
	fmt.Printf("dashcheck static OK: validated dashboards in %s", *dashDir)
	if *alertsFile != "" {
		fmt.Printf(" and alerts in %s", *alertsFile)
	}
	fmt.Println()

	if *liveURL == "" {
		return 0
	}

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	results, hasErr, err := dashcheck.RunLive(ctx, *liveURL, *dashDir, *alertsFile, nil)
	if err != nil {
		fmt.Fprintf(os.Stderr, "dashcheck live error: %v\n", err)
		return 1
	}

	var withData, noData, failed int
	for _, r := range results {
		switch r.Status {
		case dashcheck.StatusOKWithData:
			withData++
		case dashcheck.StatusOKNoData:
			noData++
		case dashcheck.StatusError:
			failed++
		}
		line := fmt.Sprintf("%-12s | %-28s | %-38s | %s", r.Status, r.Source, r.PanelOrRule, r.RefID)
		if r.Detail != "" {
			line += " | " + r.Detail
		}
		fmt.Println(line)
	}
	fmt.Printf("summary: ok_with_data=%d ok_no_data=%d errors=%d\n", withData, noData, failed)
	if hasErr {
		return 1
	}
	return 0
}
