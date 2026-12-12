// Command benchreport aggregates loadtest run directories, validates manifests and
// pre-registered validity rules, computes percentile shifts and calibration rates,
// and emits deterministic Markdown tables without fabricating missing metrics.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/benchreport"
)

func main() {
	os.Exit(run())
}

func run() int {
	runsDir := flag.String("runs-dir", "docs/perf/loadtest", "directory containing run-id subdirectories")
	outFile := flag.String("out", "", "optional path to write markdown report")
	calibrate := flag.Bool("calibrate", false, "compute calibration summary from S0 runs")
	ratesOut := flag.String("rates-out", "loadtest/rates.json", "output path for generated rates.json when -calibrate is set")
	updateBenchmarks := flag.String("update-benchmarks", "", "path to docs/BENCHMARKS.md to update marked sections")
	includeInvalid := flag.Bool("include-invalid", true, "include invalid and rig-limited runs with explicit labels")
	includeSmoke := flag.Bool("include-smoke", false, "include smoke runs")
	allowDirty := flag.Bool("allow-dirty", true, "allow reporting dirty-tree runs with explicit +DIRTY label")
	flag.Parse()

	runs, err := benchreport.DiscoverRuns(*runsDir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "benchreport: %v\n", err)
		return 1
	}

	if *calibrate {
		rates := benchreport.EvaluateCalibration(runs)
		data, err := json.MarshalIndent(rates, "", "  ")
		if err != nil {
			fmt.Fprintf(os.Stderr, "benchreport: marshal rates: %v\n", err)
			return 1
		}
		if err := os.WriteFile(*ratesOut, append(data, '\n'), 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "benchreport: write %s: %v\n", *ratesOut, err)
			return 1
		}
		fmt.Printf("Calibration verdict: %s (bottleneck=%s)\n", rates.CalibrationVerdict, rates.Bottleneck)
		fmt.Printf("Rates: R_backend_max=%d R_k6_max=%d R_gw_sat=%d -> R_sat=%d (25%%=%d, 50%%=%d, 75%%=%d)\n",
			rates.RBackendMax, rates.RK6Max, rates.RGWSat, rates.RSat, rates.R25, rates.R50, rates.R75)
		return 0
	}

	runsTable, err := benchreport.RenderRunsTable(runs, *includeInvalid, *includeSmoke, *allowDirty)
	if err != nil {
		fmt.Fprintf(os.Stderr, "benchreport: %v\n", err)
		return 1
	}
	shifts := benchreport.ComputeShifts(runs, *includeInvalid)
	shiftsTable := benchreport.RenderShiftsTable(shifts)
	scenariosTable := benchreport.RenderScenariosTable(runs)

	combined := "## Load Test Runs\n\n" + runsTable + "\n## Gateway-Added Latency (Percentile Shifts)\n\n" + shiftsTable + "\n## Scenario Analysis (S2–S7)\n\n" + scenariosTable

	if *updateBenchmarks != "" {
		err := benchreport.UpdateBenchmarksFile(*updateBenchmarks, map[string]string{
			"runs":      runsTable,
			"shifts":    shiftsTable,
			"scenarios": scenariosTable,
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "benchreport: update %s: %v\n", *updateBenchmarks, err)
			return 1
		}
	}

	if *outFile != "" {
		if err := os.WriteFile(*outFile, []byte(combined), 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "benchreport: write %s: %v\n", *outFile, err)
			return 1
		}
	} else {
		fmt.Print(combined)
	}
	return 0
}
