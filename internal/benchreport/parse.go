package benchreport

import (
	"bufio"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

// LoadRun reads all available artifacts in a run directory without fabricating missing values.
func LoadRun(dir string) (RunArtifact, error) {
	art := RunArtifact{
		Dir:            dir,
		StageLatency:   make(map[string]LatencyStats),
		StageCounts:    make(map[string]int64),
		StageFailRates: make(map[string]float64),
		Resources:      make(map[string]ServiceResource),
	}

	mPath := filepath.Join(dir, "manifest.json")
	if mBytes, err := os.ReadFile(mPath); err == nil {
		if err := json.Unmarshal(mBytes, &art.Manifest); err == nil {
			art.HasManifest = true
			if d, err := time.ParseDuration(art.Manifest.MeasureDuration); err == nil {
				art.MeasureDuration = d
			} else if art.Manifest.MeasureStartUTC != "" && art.Manifest.EndTimeUTC != "" {
				if t0, err0 := time.Parse(time.RFC3339, art.Manifest.MeasureStartUTC); err0 == nil {
					if t1, err1 := time.Parse(time.RFC3339, art.Manifest.EndTimeUTC); err1 == nil && t1.After(t0) {
						art.MeasureDuration = t1.Sub(t0)
					}
				}
			}
		}
	}

	sPath := filepath.Join(dir, "summary.json")
	if sBytes, err := os.ReadFile(sPath); err == nil {
		if err := parseK6Summary(sBytes, &art); err == nil {
			art.HasSummary = true
		}
	}

	_ = parseResourcesCSV(filepath.Join(dir, "resources.csv"), &art)
	_ = parseContainersJSON(filepath.Join(dir, "containers.json"), &art)
	_ = parseRedisPair(filepath.Join(dir, "redis_before.txt"), filepath.Join(dir, "redis_after.txt"), &art)
	parsePrometheusDir(filepath.Join(dir, "prometheus"), &art)
	parsePprofGoroutinesCSV(filepath.Join(dir, "pprof_goroutines.csv"), &art)

	art.ErrorRate = computeErrorRate(art.Manifest.Scenario, art.Statuses)
	art.Validity = EvaluateValidity(art)
	return art, nil
}

// DiscoverRuns loads every direct subdirectory of runsDir sorted lexicographically by directory name.
func DiscoverRuns(runsDir string) ([]RunArtifact, error) {
	entries, err := os.ReadDir(runsDir)
	if err != nil {
		return nil, fmt.Errorf("read runs dir %q: %w", runsDir, err)
	}
	var dirs []string
	for _, e := range entries {
		if e.IsDir() {
			dirs = append(dirs, filepath.Join(runsDir, e.Name()))
		}
	}
	sort.Strings(dirs)
	out := make([]RunArtifact, 0, len(dirs))
	for _, d := range dirs {
		r, err := LoadRun(d)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, nil
}

type k6SummaryDoc struct {
	Metrics map[string]map[string]json.RawMessage `json:"metrics"`
}

func rawFloat(m map[string]json.RawMessage, key string) (float64, bool) {
	raw, ok := m[key]
	if !ok {
		return 0, false
	}
	var v float64
	if err := json.Unmarshal(raw, &v); err != nil {
		return 0, false
	}
	return v, true
}

func parseK6Summary(data []byte, art *RunArtifact) error {
	var doc k6SummaryDoc
	if err := json.Unmarshal(data, &doc); err != nil {
		return err
	}
	if doc.Metrics == nil {
		return fmt.Errorf("summary missing metrics object")
	}

	if v, ok := doc.Metrics["vus_max"]; ok {
		if f, ok2 := rawFloat(v, "max"); ok2 {
			art.VUsMax = int(f)
		} else if f, ok2 := rawFloat(v, "value"); ok2 {
			art.VUsMax = int(f)
		}
	}

	// Prefer measure-scoped dropped_iterations; fall back to total dropped_iterations if unscoped.
	for _, key := range []string{"dropped_iterations{scenario:measure}", "dropped_iterations{phase:measure}", "dropped_iterations"} {
		if m, ok := doc.Metrics[key]; ok {
			if c, ok2 := rawFloat(m, "count"); ok2 {
				art.DroppedIterations = int64(math.Round(c))
				art.HasDroppedMetric = true
				break
			}
		}
	}

	// Prefer measure-phase http_req_duration; record LatencyStats cleanly.
	for _, key := range []string{"http_req_duration{phase:measure}", "http_req_duration"} {
		if m, ok := doc.Metrics[key]; ok {
			ls := LatencyStats{Present: true}
			ls.Min, _ = rawFloat(m, "min")
			ls.Avg, _ = rawFloat(m, "avg")
			if p50, ok2 := rawFloat(m, "p(50)"); ok2 {
				ls.P50 = p50
			} else {
				ls.P50, _ = rawFloat(m, "med")
			}
			ls.P90, _ = rawFloat(m, "p(90)")
			ls.P95, _ = rawFloat(m, "p(95)")
			ls.P99, _ = rawFloat(m, "p(99)")
			ls.Max, _ = rawFloat(m, "max")
			art.Latency = ls
			break
		}
	}

	// Extract custom measurement-phase counters emitted by loadtest/k6/lib/checks.js.
	getCount := func(name string) int64 {
		if m, ok := doc.Metrics[name]; ok {
			if c, ok2 := rawFloat(m, "count"); ok2 {
				return int64(math.Round(c))
			}
		}
		return 0
	}
	art.Statuses = StatusBreakdown{
		Attempted:         getCount("lt_measure_reqs"),
		Status2xx:         getCount("lt_status_2xx"),
		Status429:         getCount("lt_status_429"),
		Status503Shed:     getCount("lt_status_503_shed"),
		Status503Other:    getCount("lt_status_503_other"),
		StatusOtherNon2xx: getCount("lt_status_other_non2xx"),
		TransportErrors:   getCount("lt_transport_errors"),
		ErrRateLimit:      getCount("lt_err_rate_limit_exceeded"),
		ErrOverloaded:     getCount("lt_err_overloaded"),
		ErrPoolOverloaded: getCount("lt_err_pool_overloaded"),
		ErrQueueTimeout:   getCount("lt_err_queue_timeout"),
		ErrCircuitOpen:    getCount("lt_err_circuit_open"),
		ErrBadGateway:     getCount("lt_err_bad_gateway"),
		ErrGatewayTimeout: getCount("lt_err_gateway_timeout"),
		ErrLimiterUnavail: getCount("lt_err_rate_limiter_unavailable"),
		ErrOther:          getCount("lt_err_other"),
	}

	if m, ok := doc.Metrics["http_reqs{phase:measure}"]; ok {
		if c, ok2 := rawFloat(m, "count"); ok2 && art.Statuses.Attempted == 0 {
			art.Statuses.Attempted = int64(math.Round(c))
		}
	}
	// k6 divides metric rate fields in summary-export by the entire test duration (warmup + measure).
	// Derive true measurement-window AchievedRPS directly from measure count / measure duration first.
	if art.MeasureDuration > 0 && art.Statuses.Attempted > 0 {
		art.AchievedRPS = float64(art.Statuses.Attempted) / art.MeasureDuration.Seconds()
	} else if m, ok := doc.Metrics["http_reqs{phase:measure}"]; ok {
		if r, ok2 := rawFloat(m, "rate"); ok2 {
			art.AchievedRPS = r
		}
	} else if m, ok := doc.Metrics["http_reqs"]; ok {
		if r, ok2 := rawFloat(m, "rate"); ok2 {
			art.AchievedRPS = r
		}
	}

	// Extract optional per-stage tagged sub-metrics (S0, S3, S4, S7).
	for k, m := range doc.Metrics {
		const pfxDur = "http_req_duration{phase:measure,stage:"
		const pfxCnt = "http_reqs{phase:measure,stage:"
		const pfxFail = "http_req_failed{phase:measure,stage:"
		if strings.HasPrefix(k, pfxDur) && strings.HasSuffix(k, "}") {
			stage := strings.TrimSuffix(strings.TrimPrefix(k, pfxDur), "}")
			ls := LatencyStats{Present: true}
			ls.Min, _ = rawFloat(m, "min")
			ls.Avg, _ = rawFloat(m, "avg")
			if p50, ok2 := rawFloat(m, "p(50)"); ok2 {
				ls.P50 = p50
			} else {
				ls.P50, _ = rawFloat(m, "med")
			}
			ls.P95, _ = rawFloat(m, "p(95)")
			ls.P99, _ = rawFloat(m, "p(99)")
			ls.Max, _ = rawFloat(m, "max")
			art.StageLatency[stage] = ls
		} else if strings.HasPrefix(k, pfxCnt) && strings.HasSuffix(k, "}") {
			stage := strings.TrimSuffix(strings.TrimPrefix(k, pfxCnt), "}")
			if c, ok2 := rawFloat(m, "count"); ok2 {
				art.StageCounts[stage] = int64(math.Round(c))
			}
		} else if strings.HasPrefix(k, pfxFail) && strings.HasSuffix(k, "}") {
			stage := strings.TrimSuffix(strings.TrimPrefix(k, pfxFail), "}")
			if v, ok2 := rawFloat(m, "value"); ok2 {
				art.StageFailRates[stage] = v
			}
		}
	}
	return nil
}

func roleForContainer(name string) string {
	l := strings.ToLower(name)
	switch {
	case strings.Contains(l, "k6"):
		return "k6"
	case strings.Contains(l, "mockbackend") || strings.Contains(l, "backend"):
		return "backend"
	case strings.Contains(l, "redis-exporter") || strings.Contains(l, "redis_exporter"):
		return "redis_exporter"
	case strings.Contains(l, "redis"):
		return "redis"
	case strings.Contains(l, "prometheus"):
		return "prometheus"
	case strings.Contains(l, "gateway-1"):
		return "gateway-1"
	case strings.Contains(l, "gateway-2"):
		return "gateway-2"
	case strings.Contains(l, "gateway-3"):
		return "gateway-3"
	case strings.Contains(l, "gateway"):
		return "gateway"
	default:
		return l
	}
}

func parseAllocatedCPU(role string, lim ResourceLimits) float64 {
	var raw string
	switch {
	case strings.HasPrefix(role, "gateway"):
		raw = lim.GatewayCPUs
	case role == "backend":
		raw = lim.BackendCPUs
	case role == "redis":
		raw = lim.RedisCPUs
	case role == "k6":
		raw = lim.K6CPUs
	case role == "prometheus":
		raw = lim.PrometheusCPUs
	}
	v, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	if err != nil || v <= 0 {
		return 0
	}
	return v
}

// ParseByteSize parses Docker stats memory fields such as "45.2MiB", "1.2GiB", "512kB".
func ParseByteSize(s string) uint64 {
	s = strings.TrimSpace(s)
	if idx := strings.IndexByte(s, '/'); idx >= 0 {
		s = strings.TrimSpace(s[:idx])
	}
	units := []struct {
		suffix string
		mult   float64
	}{
		{"GiB", 1024 * 1024 * 1024},
		{"MiB", 1024 * 1024},
		{"KiB", 1024},
		{"GB", 1000 * 1000 * 1000},
		{"MB", 1000 * 1000},
		{"kB", 1000},
		{"KB", 1000},
		{"B", 1},
	}
	for _, u := range units {
		if strings.HasSuffix(s, u.suffix) {
			num := strings.TrimSpace(strings.TrimSuffix(s, u.suffix))
			if v, err := strconv.ParseFloat(num, 64); err == nil && v >= 0 {
				return uint64(v * u.mult)
			}
			return 0
		}
	}
	return 0
}

func parseResourcesCSV(path string, art *RunArtifact) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	r := csv.NewReader(f)
	hdr, err := r.Read()
	if err != nil {
		return err
	}
	_ = hdr

	type acc struct {
		sumCPU float64
		sr     ServiceResource
	}
	byRole := make(map[string]*acc)

	for {
		rec, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil || len(rec) < 5 {
			continue
		}
		role := roleForContainer(rec[2])
		cpuStr := strings.TrimSuffix(strings.TrimSpace(rec[3]), "%")
		cpuVal, err := strconv.ParseFloat(cpuStr, 64)
		if err != nil {
			continue
		}
		memBytes := ParseByteSize(rec[4])

		entry := byRole[role]
		if entry == nil {
			entry = &acc{}
			entry.sr.Present = true
			entry.sr.AllocatedCPUs = parseAllocatedCPU(role, art.Manifest.Limits)
			byRole[role] = entry
		}
		entry.sr.Samples++
		entry.sumCPU += cpuVal
		if cpuVal > entry.sr.PeakCPUPctRaw {
			entry.sr.PeakCPUPctRaw = cpuVal
		}
		if memBytes > entry.sr.PeakMemBytes {
			entry.sr.PeakMemBytes = memBytes
		}
	}

	for role, entry := range byRole {
		if entry.sr.Samples > 0 {
			entry.sr.AvgCPUPctRaw = entry.sumCPU / float64(entry.sr.Samples)
		}
		if entry.sr.AllocatedCPUs > 0 {
			entry.sr.PeakCPUOfAlloc = entry.sr.PeakCPUPctRaw / entry.sr.AllocatedCPUs
			entry.sr.AvgCPUOfAlloc = entry.sr.AvgCPUPctRaw / entry.sr.AllocatedCPUs
		}
		art.Resources[role] = entry.sr
	}
	return nil
}

type dockerInspectEntry struct {
	Name  string `json:"Name"`
	State struct {
		OOMKilled    bool `json:"OOMKilled"`
		RestartCount int
	} `json:"State"`
	RestartCount int `json:"RestartCount"`
	HostConfig   struct {
		NanoCpus int64 `json:"NanoCpus"`
		Memory   int64 `json:"Memory"`
	} `json:"HostConfig"`
}

func parseContainersJSON(path string, art *RunArtifact) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var entries []dockerInspectEntry
	if err := json.Unmarshal(b, &entries); err != nil {
		return err
	}
	for _, e := range entries {
		role := roleForContainer(strings.TrimPrefix(e.Name, "/"))
		sr := art.Resources[role]
		sr.Present = true
		if e.HostConfig.NanoCpus > 0 && sr.AllocatedCPUs == 0 {
			sr.AllocatedCPUs = float64(e.HostConfig.NanoCpus) / 1e9
			if sr.PeakCPUPctRaw > 0 {
				sr.PeakCPUOfAlloc = sr.PeakCPUPctRaw / sr.AllocatedCPUs
				sr.AvgCPUOfAlloc = sr.AvgCPUPctRaw / sr.AllocatedCPUs
			}
		}
		restarts := e.RestartCount
		if e.State.RestartCount > restarts {
			restarts = e.State.RestartCount
		}
		sr.Restarts += restarts
		if e.State.OOMKilled {
			sr.OOMKilled = true
		}
		art.Resources[role] = sr
	}
	return nil
}

type redisSnapshotData struct {
	TotalCommands int64
	TotalUsec     int64
}

func parseRedisInfoFile(path string) (redisSnapshotData, bool) {
	f, err := os.Open(path)
	if err != nil {
		return redisSnapshotData{}, false
	}
	defer f.Close()

	var out redisSnapshotData
	found := false
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if strings.HasPrefix(line, "total_commands_processed:") {
			v, err := strconv.ParseInt(strings.TrimPrefix(line, "total_commands_processed:"), 10, 64)
			if err == nil {
				out.TotalCommands = v
				found = true
			}
		} else if strings.HasPrefix(line, "cmdstat_") {
			// cmdstat_evalsha:calls=100,usec=1234,usec_per_call=12.34,...
			parts := strings.Split(line, ":")
			if len(parts) == 2 {
				for _, kv := range strings.Split(parts[1], ",") {
					if strings.HasPrefix(kv, "usec=") {
						if u, err := strconv.ParseInt(strings.TrimPrefix(kv, "usec="), 10, 64); err == nil {
							out.TotalUsec += u
							found = true
						}
					}
				}
			}
		}
	}
	return out, found
}

func parseRedisPair(beforePath, afterPath string, art *RunArtifact) error {
	b, okB := parseRedisInfoFile(beforePath)
	a, okA := parseRedisInfoFile(afterPath)
	if !okB || !okA || a.TotalCommands < b.TotalCommands {
		return nil
	}
	deltaCmds := a.TotalCommands - b.TotalCommands
	deltaUsec := a.TotalUsec - b.TotalUsec
	rs := RedisStats{
		Present:       true,
		DeltaCommands: deltaCmds,
	}
	if art.MeasureDuration > 0 {
		rs.OpsPerSec = float64(deltaCmds) / art.MeasureDuration.Seconds()
	}
	if deltaCmds > 0 && deltaUsec >= 0 {
		rs.UsecPerCall = float64(deltaUsec) / float64(deltaCmds)
	}
	art.Redis = rs
	return nil
}

type promRangeResponse struct {
	Status string `json:"status"`
	Data   struct {
		Result []struct {
			Values [][]json.RawMessage `json:"values"`
		} `json:"result"`
	} `json:"data"`
}

func parsePromSeriesPoints(path string) (xs, ys []float64, ok bool) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, false
	}
	var resp promRangeResponse
	if err := json.Unmarshal(b, &resp); err != nil || resp.Status != "success" || len(resp.Data.Result) == 0 {
		return nil, nil, false
	}
	for _, pair := range resp.Data.Result[0].Values {
		if len(pair) != 2 {
			continue
		}
		var ts float64
		var valStr string
		if err := json.Unmarshal(pair[0], &ts); err != nil {
			continue
		}
		if err := json.Unmarshal(pair[1], &valStr); err != nil {
			continue
		}
		v, err := strconv.ParseFloat(valStr, 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
			continue
		}
		xs = append(xs, ts)
		ys = append(ys, v)
	}
	return xs, ys, len(ys) > 0
}

func parsePrometheusDir(dir string, art *RunArtifact) {
	if _, err := os.Stat(dir); err != nil {
		return
	}
	var ps PromSeriesStats
	if _, ys, ok := parsePromSeriesPoints(filepath.Join(dir, "gateway_pre_upstream_p50.json")); ok {
		ps.Available = true
		m := MedianFloat(ys) * 1000.0
		ps.PreUpstreamP50Ms = &m
	}
	if _, ys, ok := parsePromSeriesPoints(filepath.Join(dir, "gateway_pre_upstream_p99.json")); ok {
		ps.Available = true
		m := MedianFloat(ys) * 1000.0
		ps.PreUpstreamP99Ms = &m
	}
	if xs, ys, ok := parsePromSeriesPoints(filepath.Join(dir, "gateway_goroutines.json")); ok {
		ps.Available = true
		s, e := ys[0], ys[len(ys)-1]
		ps.GoroutinesStart = &s
		ps.GoroutinesEnd = &e
		if len(xs) >= 2 {
			slopePerHr := LinearRegressionSlope(xs, ys) * 3600.0
			ps.GoroutinesSlopeHr = &slopePerHr
		}
	}
	if xs, ys, ok := parsePromSeriesPoints(filepath.Join(dir, "gateway_heap.json")); ok && len(xs) >= 2 {
		ps.Available = true
		slopeMiBHr := (LinearRegressionSlope(xs, ys) / (1024 * 1024)) * 3600.0
		ps.HeapInUseSlopeMiBHr = &slopeMiBHr
	}
	if xs, ys, ok := parsePromSeriesPoints(filepath.Join(dir, "gateway_rss.json")); ok && len(xs) >= 2 {
		ps.Available = true
		slopeMiBHr := (LinearRegressionSlope(xs, ys) / (1024 * 1024)) * 3600.0
		ps.RSSSlopeMiBHr = &slopeMiBHr
	}
	if xs, ys, ok := parsePromSeriesPoints(filepath.Join(dir, "gateway_open_fds.json")); ok && len(xs) >= 2 {
		ps.Available = true
		slopeHr := LinearRegressionSlope(xs, ys) * 3600.0
		ps.OpenFDsSlopeHr = &slopeHr
	}
	if hits, ok := parsePromCounterDelta(filepath.Join(dir, "gateway_redis_pool_hits.json")); ok {
		ps.Available = true
		ps.PoolHits = &hits
	}
	if misses, ok := parsePromCounterDelta(filepath.Join(dir, "gateway_redis_pool_misses.json")); ok {
		ps.Available = true
		ps.PoolMisses = &misses
	}
	if timeouts, ok := parsePromCounterDelta(filepath.Join(dir, "gateway_redis_pool_timeouts.json")); ok {
		ps.Available = true
		ps.PoolTimeouts = &timeouts
	}
	art.Prom = ps
}

func parsePromCounterDelta(path string) (int64, bool) {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, false
	}
	var resp promRangeResponse
	if err := json.Unmarshal(b, &resp); err != nil || resp.Status != "success" || len(resp.Data.Result) == 0 {
		return 0, false
	}
	var sumDelta int64
	haveAny := false
	for _, series := range resp.Data.Result {
		if len(series.Values) == 0 {
			continue
		}
		var firstVal, lastVal float64
		var gotFirst bool
		for _, pair := range series.Values {
			if len(pair) != 2 {
				continue
			}
			var valStr string
			if err := json.Unmarshal(pair[1], &valStr); err != nil {
				continue
			}
			v, err := strconv.ParseFloat(valStr, 64)
			if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
				continue
			}
			if !gotFirst {
				firstVal = v
				gotFirst = true
			}
			lastVal = v
		}
		if gotFirst {
			haveAny = true
			if lastVal >= firstVal {
				sumDelta += int64(math.Round(lastVal - firstVal))
			} else {
				sumDelta += int64(math.Round(lastVal))
			}
		}
	}
	return sumDelta, haveAny
}

func parsePprofGoroutinesCSV(path string, art *RunArtifact) {
	f, err := os.Open(path)
	if err != nil {
		return
	}
	defer f.Close()
	r := csv.NewReader(f)
	_, _ = r.Read() // header
	var xs, ys []float64
	for {
		rec, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil || len(rec) < 3 {
			continue
		}
		ts, err1 := time.Parse(time.RFC3339, strings.TrimSpace(rec[0]))
		cnt, err2 := strconv.ParseFloat(strings.TrimSpace(rec[2]), 64)
		if err1 != nil || err2 != nil {
			continue
		}
		xs = append(xs, float64(ts.Unix()))
		ys = append(ys, cnt)
	}
	if len(ys) > 0 {
		art.Prom.Available = true
		s, e := ys[0], ys[len(ys)-1]
		art.Prom.PprofGorStart = &s
		art.Prom.PprofGorEnd = &e
		if len(xs) >= 2 {
			slopeHr := LinearRegressionSlope(xs, ys) * 3600.0
			art.Prom.PprofGorSlopeHr = &slopeHr
		}
	}
}
