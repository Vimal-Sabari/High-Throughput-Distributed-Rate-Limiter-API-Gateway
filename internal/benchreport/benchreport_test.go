package benchreport_test

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/benchreport"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/quotacheck"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/redisstore"
)

func writeRunFixture(t *testing.T, baseDir, name string, man *benchreport.Manifest, sumJSON, resCSV string) string {
	t.Helper()
	dir := filepath.Join(baseDir, name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if man != nil {
		b, err := json.MarshalIndent(man, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "manifest.json"), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if sumJSON != "" {
		if err := os.WriteFile(filepath.Join(dir, "summary.json"), []byte(sumJSON), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if resCSV != "" {
		if err := os.WriteFile(filepath.Join(dir, "resources.csv"), []byte(resCSV), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func makeSummary(dropped, reqs, s200, s429, s503Shed, s503Other, txErr int64, p50, p95, p99, maxMs float64) string {
	doc := map[string]any{
		"metrics": map[string]any{
			"vus_max":                              map[string]any{"max": 24},
			"dropped_iterations{scenario:measure}": map[string]any{"count": dropped},
			"http_reqs{phase:measure}":             map[string]any{"count": reqs, "rate": float64(reqs) / 10.0},
			"lt_measure_reqs":                      map[string]any{"count": reqs},
			"lt_status_2xx":                        map[string]any{"count": s200},
			"lt_status_429":                        map[string]any{"count": s429},
			"lt_status_503_shed":                   map[string]any{"count": s503Shed},
			"lt_status_503_other":                  map[string]any{"count": s503Other},
			"lt_transport_errors":                  map[string]any{"count": txErr},
			"http_req_duration{phase:measure}": map[string]any{
				"min":   0.1,
				"avg":   p50,
				"p(50)": p50,
				"p(95)": p95,
				"p(99)": p99,
				"max":   maxMs,
			},
		},
	}
	b, _ := json.Marshal(doc)
	return string(b)
}

func TestValidityRulesMissingDataAndDirtyControls(t *testing.T) {
	tmp := t.TempDir()

	baseMan := func(id, scenario string, dirty, smoke bool) *benchreport.Manifest {
		return &benchreport.Manifest{
			RunID:             id,
			Scenario:          scenario,
			Variant:           "v1",
			Arm:               "gateway",
			Smoke:             smoke,
			GitCommit:         "abc123",
			GitDirty:          dirty,
			GoVersion:         "go1.26.0",
			K6Version:         "k6 v2.2.0",
			HostCPUModel:      "test-cpu",
			HostPhysicalCores: 8,
			HostLogicalCPUs:   16,
			Replicas:          1,
			BackendInstances:  1,
			TargetRate:        500,
			BackendDelay:      "0ms",
			MeasureDuration:   "10s",
			Limits: benchreport.ResourceLimits{
				GatewayCPUs: "2.0",
				BackendCPUs: "2.0",
				K6CPUs:      "3.0",
			},
		}
	}

	csvHeader := "timestamp_utc,self_sample_ms,container,cpu_pct,mem_usage,mem_pct,net_io,block_io,pids\n"

	// 1. Valid clean run with missing optional Redis/Prom -> must render "not collected".
	writeRunFixture(t, tmp, "01-valid",
		baseMan("01-valid", "s1_overhead", false, false),
		makeSummary(0, 5000, 5000, 0, 0, 0, 0, 1.2, 2.5, 4.1, 9.0),
		csvHeader+"2026-01-01T00:00:00Z,100,compose-gateway-1-1,40.0%,64MiB / 512MiB,12%,0/0,0/0,10\n"+
			"2026-01-01T00:00:02Z,100,compose-mockbackend-1,20.0%,32MiB / 512MiB,6%,0/0,0/0,8\n",
	)

	// 2. Rig-limited via dropped_iterations > 0.
	writeRunFixture(t, tmp, "02-dropped",
		baseMan("02-dropped", "s1_overhead", false, false),
		makeSummary(12, 4988, 4988, 0, 0, 0, 0, 1.5, 3.0, 6.0, 15.0),
		"",
	)

	// 3. Negative control 1: saturated backend (>= 70% of backend 0.25 CPU allocation -> 21.0% raw = 84% of 0.25c).
	satMan := baseMan("03-sat-backend", "s1_overhead", false, false)
	satMan.Limits.BackendCPUs = "0.25"
	writeRunFixture(t, tmp, "03-sat-backend",
		satMan,
		makeSummary(0, 5000, 5000, 0, 0, 0, 0, 5.0, 10.0, 20.0, 30.0),
		csvHeader+"2026-01-01T00:00:00Z,100,compose-mockbackend-1,21.0%,32MiB / 512MiB,6%,0/0,0/0,8\n",
	)

	// 4. Invalid run: unexpected 429 in non-binding overhead scenario + missing summary file case.
	writeRunFixture(t, tmp, "04-unexpected-429",
		baseMan("04-unexpected-429", "s1_overhead", false, false),
		makeSummary(0, 5000, 4990, 10, 0, 0, 0, 1.0, 2.0, 3.0, 5.0),
		"",
	)
	writeRunFixture(t, tmp, "05-missing-summary", baseMan("05-missing-summary", "s1_overhead", false, false), "", "")

	// 5. Smoke run (excluded by default).
	writeRunFixture(t, tmp, "06-smoke",
		baseMan("06-smoke", "s1_overhead", false, true),
		makeSummary(0, 200, 200, 0, 0, 0, 0, 1.0, 1.5, 2.0, 3.0),
		"",
	)

	// 6. Dirty-tree run.
	writeRunFixture(t, tmp, "07-dirty",
		baseMan("07-dirty", "s1_overhead", true, false),
		makeSummary(0, 5000, 5000, 0, 0, 0, 0, 1.1, 2.2, 3.3, 4.4),
		"",
	)

	runs, err := benchreport.DiscoverRuns(tmp)
	if err != nil {
		t.Fatalf("DiscoverRuns: %v", err)
	}
	if len(runs) != 7 {
		t.Fatalf("discovered %d runs, want 7", len(runs))
	}

	byID := map[string]benchreport.RunArtifact{}
	for _, r := range runs {
		byID[filepath.Base(r.Dir)] = r
	}

	if byID["01-valid"].Validity.Status != benchreport.VerdictValid {
		t.Fatalf("01-valid got %+v", byID["01-valid"].Validity)
	}
	if byID["02-dropped"].Validity.Status != benchreport.VerdictRigLimited {
		t.Fatalf("02-dropped got %+v, want RIG-LIMITED", byID["02-dropped"].Validity)
	}
	if byID["03-sat-backend"].Validity.Status != benchreport.VerdictRigLimited {
		t.Fatalf("03-sat-backend got %+v, want RIG-LIMITED", byID["03-sat-backend"].Validity)
	}
	if byID["04-unexpected-429"].Validity.Status != benchreport.VerdictInvalid {
		t.Fatalf("04-unexpected-429 got %+v, want INVALID", byID["04-unexpected-429"].Validity)
	}
	if byID["05-missing-summary"].Validity.Status != benchreport.VerdictInvalid {
		t.Fatalf("05-missing-summary got %+v, want INVALID", byID["05-missing-summary"].Validity)
	}
	if byID["06-smoke"].Validity.Status != benchreport.VerdictSmoke {
		t.Fatalf("06-smoke got %+v, want SMOKE", byID["06-smoke"].Validity)
	}
	if !byID["07-dirty"].Validity.Dirty {
		t.Fatal("07-dirty expected Dirty=true")
	}

	// allowDirty=false must refuse dirty runs cleanly.
	if _, err := benchreport.RenderRunsTable(runs, true, false, false); err == nil {
		t.Fatal("expected error rendering dirty run with allowDirty=false")
	}

	// Deterministic rendering, smoke excluded, missing metrics rendered as "not collected".
	out1, err := benchreport.RenderRunsTable(runs, true, false, true)
	if err != nil {
		t.Fatalf("RenderRunsTable: %v", err)
	}
	out2, err := benchreport.RenderRunsTable(runs, true, false, true)
	if err != nil {
		t.Fatalf("RenderRunsTable second pass: %v", err)
	}
	if out1 != out2 {
		t.Fatal("RenderRunsTable is non-deterministic")
	}
	if strings.Contains(out1, "06-smoke") {
		t.Fatal("smoke run leaked into report table")
	}
	if !strings.Contains(out1, "VALID+DIRTY") {
		t.Fatal("missing explicit +DIRTY label")
	}
	if !strings.Contains(out1, benchreport.MissingValue) {
		t.Fatalf("expected missing fields rendered as %q", benchreport.MissingValue)
	}
}

func TestShiftComputationAgainstHandComputedValues(t *testing.T) {
	tmp := t.TempDir()

	directP50 := []float64{1.4, 1.0, 1.8, 1.2, 1.6} // sorted: 1.0, 1.2, 1.4, 1.6, 1.8 -> med=1.4, min=1.0, max=1.8
	directP95 := []float64{2.4, 2.0, 2.8, 2.2, 2.6} // med=2.4
	directP99 := []float64{4.0, 3.0, 5.0, 3.5, 4.5} // med=4.0, min=3.0, max=5.0
	gwP50 := []float64{2.1, 2.3, 1.9, 2.5, 2.7}     // sorted: 1.9, 2.1, 2.3, 2.5, 2.7 -> med=2.3, shift=+0.9
	gwP95 := []float64{3.9, 3.7, 3.5, 4.1, 4.3}     // med=3.9, shift=+1.5
	gwP99 := []float64{6.2, 5.8, 5.4, 6.6, 7.0}     // med=6.2, shift=+2.2

	for i := 0; i < 5; i++ {
		writeRunFixture(t, tmp, "rep-d-"+string(rune('1'+i)),
			&benchreport.Manifest{
				RunID: "d" + string(rune('1'+i)), Scenario: "s1_overhead", Variant: "v5-full",
				Arm: "direct", TargetRate: 500, BackendDelay: "0ms", MeasureDuration: "10s",
			},
			makeSummary(0, 5000, 5000, 0, 0, 0, 0, directP50[i], directP95[i], directP99[i], directP99[i]+1), "",
		)
		writeRunFixture(t, tmp, "rep-g-"+string(rune('1'+i)),
			&benchreport.Manifest{
				RunID: "g" + string(rune('1'+i)), Scenario: "s1_overhead", Variant: "v5-full",
				Arm: "gateway", TargetRate: 500, BackendDelay: "0ms", MeasureDuration: "10s",
			},
			makeSummary(0, 5000, 5000, 0, 0, 0, 0, gwP50[i], gwP95[i], gwP99[i], gwP99[i]+1), "",
		)
	}

	runs, err := benchreport.DiscoverRuns(tmp)
	if err != nil {
		t.Fatal(err)
	}
	shifts := benchreport.ComputeShifts(runs, false)
	if len(shifts) != 1 {
		t.Fatalf("got %d shift groups, want 1", len(shifts))
	}
	s := shifts[0]
	approx := func(got, want float64, label string) {
		if math.Abs(got-want) > 1e-9 {
			t.Fatalf("%s = %v, want %v", label, got, want)
		}
	}
	approx(s.Direct.P50Med, 1.4, "Direct P50Med")
	approx(s.Direct.P99Min, 3.0, "Direct P99Min")
	approx(s.Direct.P99Max, 5.0, "Direct P99Max")
	approx(s.Gateway.P50Med, 2.3, "Gateway P50Med")
	approx(s.ShiftP50Ms, 0.9, "ShiftP50")
	approx(s.ShiftP95Ms, 1.5, "ShiftP95")
	approx(s.ShiftP99Ms, 2.2, "ShiftP99")

	// Slope check on exact line y = 2x + 3.
	slope := benchreport.LinearRegressionSlope([]float64{0, 1, 2, 3}, []float64{3, 5, 7, 9})
	approx(slope, 2.0, "LinearRegressionSlope")
}

func TestEnforcementBoundsAndNegativeControlLocalBypass(t *testing.T) {
	span := 20 * time.Second
	limit := 200
	burst := 100
	per := time.Second

	tbUpper := quotacheck.TokenBucketBound(burst, limit, per, span)
	tbMin := quotacheck.TokenBucketMinExpected(burst, limit, per, span, quotacheck.DefaultMinAdmitRatio)

	// Just inside bound -> PASS.
	vPass := benchreport.EvaluateEnforcement("tb", limit, burst, per, span, int64(tbUpper), 8000-int64(tbUpper))
	if !vPass.Pass {
		t.Fatalf("expected PASS just inside bound (%d): %+v", tbUpper, vPass)
	}

	// Just over bound (Negative control 2: e.g. 3 replicas with local limiting admitting ~3x) -> FAIL.
	vOver := benchreport.EvaluateEnforcement("tb", limit, burst, per, span, int64(tbUpper+1), 8000-int64(tbUpper+1))
	if vOver.Pass || !strings.Contains(vOver.Reason, "over-admission") {
		t.Fatalf("expected over-admission FAIL: %+v", vOver)
	}
	v3RepLocal := benchreport.EvaluateEnforcement("tb", limit, burst, per, span, int64(3*limit*20), 100)
	if v3RepLocal.Pass {
		t.Fatalf("expected 3-replica local bypass negative control to FAIL: %+v", v3RepLocal)
	}

	// Under-admission -> FAIL.
	vUnder := benchreport.EvaluateEnforcement("tb", limit, burst, per, span, int64(tbMin-1), 8000)
	if vUnder.Pass || !strings.Contains(vUnder.Reason, "under-admission") {
		t.Fatalf("expected under-admission FAIL: %+v", vUnder)
	}

	// Sliding window inside & over.
	swUpper := quotacheck.SlidingWindowBound(limit, per, span)
	swPass := benchreport.EvaluateEnforcement("swl", limit, 0, per, span, int64(swUpper), 5000)
	if !swPass.Pass {
		t.Fatalf("expected SWL PASS: %+v", swPass)
	}
	swOver := benchreport.EvaluateEnforcement("swl", limit, 0, per, span, int64(swUpper+1), 5000)
	if swOver.Pass {
		t.Fatalf("expected SWL FAIL over bound: %+v", swOver)
	}
}

func TestLoadtestRouteConfigsStrictValidation(t *testing.T) {
	root := filepath.Join("..", "..", "loadtest", "config")
	files, err := filepath.Glob(filepath.Join(root, "routes.*.json"))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 7 {
		t.Fatalf("expected 7 route config files in %s, found %d", root, len(files))
	}
	for _, f := range files {
		cfg, err := config.LoadRoutesFile(f)
		if err != nil {
			t.Fatalf("%s decode failed: %v", f, err)
		}
		if err := config.Validate(cfg); err != nil {
			t.Fatalf("%s validation failed: %v", f, err)
		}
		for _, p := range cfg.Policies {
			if p.Algorithm == "sliding_window" && p.Limit > redisstore.DefaultMaxLimit {
				t.Fatalf("%s policy %q sliding_window Limit=%d exceeds redisstore.DefaultMaxLimit=%d",
					f, p.ID, p.Limit, redisstore.DefaultMaxLimit)
			}
		}
	}
}

func TestComposeOverlayResourceAndTrustedProxyRules(t *testing.T) {
	baseBytes, err := os.ReadFile(filepath.Join("..", "..", "deployments", "compose", "docker-compose.yml"))
	if err != nil {
		t.Fatal(err)
	}
	obsBytes, err := os.ReadFile(filepath.Join("..", "..", "deployments", "compose", "docker-compose.observability.yml"))
	if err != nil {
		t.Fatal(err)
	}
	ltBytes, err := os.ReadFile(filepath.Join("..", "..", "deployments", "compose", "docker-compose.loadtest.yml"))
	if err != nil {
		t.Fatal(err)
	}

	baseStr, obsStr, ltStr := string(baseBytes), string(obsBytes), string(ltBytes)
	if strings.Contains(baseStr, "GATEWAY_TRUSTED_PROXIES") || strings.Contains(obsStr, "GATEWAY_TRUSTED_PROXIES") {
		t.Fatal("GATEWAY_TRUSTED_PROXIES must appear ONLY in docker-compose.loadtest.yml")
	}
	if strings.Contains(baseStr, "172.28.0.0/16") || strings.Contains(obsStr, "172.28.0.0/16") {
		t.Fatal("loadtest subnet 172.28.0.0/16 must appear ONLY in docker-compose.loadtest.yml")
	}
	for _, req := range []string{"cpus:", "mem_limit:", "grafana/k6:2.2.0", "profiles: [\"k6\"]", "GATEWAY_TRUSTED_PROXIES", "TEST-ONLY", "172.28.0.0/16"} {
		if !strings.Contains(ltStr, req) {
			t.Fatalf("docker-compose.loadtest.yml missing %q", req)
		}
	}
}

func TestReplaceMarkedSectionDeterministic(t *testing.T) {
	doc := "Header\n<!-- benchreport:begin id=runs -->\nold\n<!-- benchreport:end -->\nFooter\n"
	out, err := benchreport.ReplaceMarkedSection(doc, "runs", "| new |")
	if err != nil {
		t.Fatal(err)
	}
	want := "Header\n<!-- benchreport:begin id=runs -->\n| new |\n<!-- benchreport:end -->\nFooter\n"
	if out != want {
		t.Fatalf("ReplaceMarkedSection mismatch:\ngot:\n%s\nwant:\n%s", out, want)
	}
}

func TestRenderScenariosAndPprofSlopes(t *testing.T) {
	tmp := t.TempDir()

	// S2 passing + negative-control failing runs.
	writeRunFixture(t, tmp, "s2-pass",
		&benchreport.Manifest{
			RunID: "s2-pass", Scenario: "s2_enforcement", LimiterAlgorithm: "token_bucket",
			LimiterBackend: "redis", Replicas: 3, MeasureDuration: "20s",
		},
		makeSummary(0, 16000, 4050, 11950, 0, 0, 0, 1.0, 2.0, 3.0, 5.0),
		"",
	)
	writeRunFixture(t, tmp, "s2-fail",
		&benchreport.Manifest{
			RunID: "s2-fail", Scenario: "s2_enforcement", LimiterAlgorithm: "token_bucket",
			LimiterBackend: "local", Replicas: 3, MeasureDuration: "20s",
		},
		makeSummary(0, 16000, 12050, 3950, 0, 0, 0, 1.0, 2.0, 3.0, 5.0),
		"",
	)

	// S5 soak with exact +60/hr pprof goroutine slope (+1 goroutine every 60s).
	soakDir := writeRunFixture(t, tmp, "s5-soak",
		&benchreport.Manifest{
			RunID: "s5-soak", Scenario: "s5_soak", Replicas: 1, MeasureDuration: "30m",
		},
		makeSummary(0, 50000, 50000, 0, 0, 0, 0, 1.1, 2.2, 3.3, 6.0),
		"",
	)
	pprofCSV := "timestamp_utc,admin_url,goroutines\n" +
		"2026-01-01T00:00:00Z,http://127.0.0.1:9201,10\n" +
		"2026-01-01T00:01:00Z,http://127.0.0.1:9201,11\n" +
		"2026-01-01T00:02:00Z,http://127.0.0.1:9201,12\n"
	if err := os.WriteFile(filepath.Join(soakDir, "pprof_goroutines.csv"), []byte(pprofCSV), 0o644); err != nil {
		t.Fatal(err)
	}

	runs, err := benchreport.DiscoverRuns(tmp)
	if err != nil {
		t.Fatal(err)
	}
	md := benchreport.RenderScenariosTable(runs)
	if !strings.Contains(md, "| `s2-pass` | token_bucket | 3 | redis |") || !strings.Contains(md, "| PASS |") {
		t.Fatalf("missing s2-pass PASS row in:\n%s", md)
	}
	if !strings.Contains(md, "| `s2-fail` |") || !strings.Contains(md, "over-admission") {
		t.Fatalf("missing s2-fail over-admission FAIL row in:\n%s", md)
	}
	if !strings.Contains(md, "+60.000/hr") {
		t.Fatalf("expected pprof goroutines slope +60.000/hr in:\n%s", md)
	}
}
