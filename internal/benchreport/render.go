package benchreport

import (
	"fmt"
	"os"
	"sort"
	"strings"
	"time"
)

func fmtFloatOrMissing(present bool, v float64, unit string) string {
	if !present {
		return MissingValue
	}
	if unit == "" {
		return fmt.Sprintf("%.2f", v)
	}
	return fmt.Sprintf("%.2f %s", v, unit)
}

func fmtCPUOfAlloc(sr ServiceResource) string {
	if !sr.Present || sr.Samples == 0 {
		return MissingValue
	}
	if sr.AllocatedCPUs > 0 {
		return fmt.Sprintf("%.1f%% raw (%.1f%% of %.1fc)", sr.PeakCPUPctRaw, sr.PeakCPUOfAlloc, sr.AllocatedCPUs)
	}
	return fmt.Sprintf("%.1f%% raw", sr.PeakCPUPctRaw)
}

func fmtMemMiB(sr ServiceResource) string {
	if !sr.Present || sr.PeakMemBytes == 0 {
		return MissingValue
	}
	return fmt.Sprintf("%.1f MiB", float64(sr.PeakMemBytes)/(1024*1024))
}

// FormatVerdictLabel renders the explicit verdict badge required by Rule 4 and report labeling rules.
func FormatVerdictLabel(v RunValidity) string {
	base := string(v.Status)
	if v.Dirty {
		base += "+DIRTY"
	}
	if len(v.Reasons) > 0 && v.Status != VerdictValid {
		return fmt.Sprintf("%s (%s)", base, strings.Join(v.Reasons, "; "))
	}
	return base
}

// RenderRunsTable emits deterministic Markdown for all discovered runs (excluding smoke runs unless requested).
func RenderRunsTable(runs []RunArtifact, includeInvalid, includeSmoke, allowDirty bool) (string, error) {
	sorted := append([]RunArtifact(nil), runs...)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].Manifest.RunID < sorted[j].Manifest.RunID
	})

	var sb strings.Builder
	sb.WriteString("| Run ID | Scenario | Variant / Arm | Hardware & Toolchain | Replicas / BE | Dur / VUs | Target RPS | Achieved RPS | p50 / p95 / p99 / Max (ms) | Error Rate | GW CPU & Mem | Backend CPU | Redis ops/s | Verdict | Artifacts |\n")
	sb.WriteString("| --- | --- | --- | --- | --- | --- | ---: | ---: | --- | ---: | --- | --- | ---: | --- | --- |\n")

	rows := 0
	for _, r := range sorted {
		if r.Validity.Status == VerdictSmoke && !includeSmoke {
			continue
		}
		if !includeInvalid && r.Validity.Status != VerdictValid {
			continue
		}
		if r.Validity.Dirty && !allowDirty {
			return "", fmt.Errorf("run %q has git_dirty=true (pass explicit label/allow-dirty mode to render)", r.Manifest.RunID)
		}

		hw := MissingValue
		if r.HasManifest {
			hw = fmt.Sprintf("%s (%dc/%dT); %s; %s", r.Manifest.HostCPUModel, r.Manifest.HostPhysicalCores, r.Manifest.HostLogicalCPUs, r.Manifest.GoVersion, r.Manifest.K6Version)
		}

		repBE := MissingValue
		if r.HasManifest {
			repBE = fmt.Sprintf("%d / %d", r.Manifest.Replicas, r.Manifest.BackendInstances)
		}

		durVU := MissingValue
		if r.HasManifest {
			vusStr := MissingValue
			if r.VUsMax > 0 {
				vusStr = fmt.Sprintf("%d", r.VUsMax)
			}
			durVU = fmt.Sprintf("%s / %s VUs", r.Manifest.MeasureDuration, vusStr)
		}

		targetStr := MissingValue
		if r.HasManifest && r.Manifest.TargetRate > 0 {
			targetStr = fmt.Sprintf("%d", r.Manifest.TargetRate)
		}

		achStr := fmtFloatOrMissing(r.HasSummary && r.AchievedRPS > 0, r.AchievedRPS, "")

		latStr := MissingValue
		if r.Latency.Present {
			latStr = fmt.Sprintf("%.2f / %.2f / %.2f / %.2f", r.Latency.P50, r.Latency.P95, r.Latency.P99, r.Latency.Max)
		}

		errStr := MissingValue
		if r.HasSummary && r.Statuses.Attempted > 0 {
			errStr = fmt.Sprintf("%.3f%% (2xx:%d 429:%d shed503:%d oth:%d tx:%d)",
				r.ErrorRate*100, r.Statuses.Status2xx, r.Statuses.Status429,
				r.Statuses.Status503Shed, r.Statuses.Status503Other+r.Statuses.StatusOtherNon2xx, r.Statuses.TransportErrors)
		}

		gwRes := r.Resources["gateway-1"]
		if !gwRes.Present {
			gwRes = r.Resources["gateway"]
		}
		gwStr := fmt.Sprintf("%s / %s", fmtCPUOfAlloc(gwRes), fmtMemMiB(gwRes))
		beStr := fmtCPUOfAlloc(r.Resources["backend"])

		redisStr := MissingValue
		if r.Redis.Present {
			redisStr = fmt.Sprintf("%.0f (%.1fus/call)", r.Redis.OpsPerSec, r.Redis.UsecPerCall)
		}

		variantArm := fmt.Sprintf("%s / %s", r.Manifest.Variant, r.Manifest.Arm)
		sb.WriteString(fmt.Sprintf("| `%s` | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | `%s` |\n",
			r.Manifest.RunID, r.Manifest.Scenario, variantArm, hw, repBE, durVU, targetStr, achStr,
			latStr, errStr, gwStr, beStr, redisStr, FormatVerdictLabel(r.Validity), r.Dir))
		rows++
	}
	if rows == 0 {
		sb.WriteString("| *(none)* | — | — | — | — | — | — | — | — | — | — | — | — | — | — |\n")
	}
	return sb.String(), nil
}

// RenderShiftsTable renders matched DIRECT vs GATEWAY percentile shifts from interleaved runs.
func RenderShiftsTable(shifts []ShiftReport) string {
	var sb strings.Builder
	sb.WriteString("| Variant | Rate (RPS) | Backend Delay | Direct p50/p95/p99 med (min..max ms) | Gateway p50/p95/p99 med (min..max ms) | Shift p50 / p95 / p99 (ms) | Prom pre_upstream p50 / p99 (ms) |\n")
	sb.WriteString("| --- | ---: | ---: | --- | --- | --- | --- |\n")
	if len(shifts) == 0 {
		sb.WriteString("| *(none)* | — | — | — | — | — | — |\n")
		return sb.String()
	}
	for _, s := range shifts {
		dStr := fmt.Sprintf("%.2f (%.2f..%.2f) / %.2f (%.2f..%.2f) / %.2f (%.2f..%.2f)",
			s.Direct.P50Med, s.Direct.P50Min, s.Direct.P50Max,
			s.Direct.P95Med, s.Direct.P95Min, s.Direct.P95Max,
			s.Direct.P99Med, s.Direct.P99Min, s.Direct.P99Max)
		gStr := fmt.Sprintf("%.2f (%.2f..%.2f) / %.2f (%.2f..%.2f) / %.2f (%.2f..%.2f)",
			s.Gateway.P50Med, s.Gateway.P50Min, s.Gateway.P50Max,
			s.Gateway.P95Med, s.Gateway.P95Min, s.Gateway.P95Max,
			s.Gateway.P99Med, s.Gateway.P99Min, s.Gateway.P99Max)
		shiftStr := fmt.Sprintf("%+.2f / %+.2f / %+.2f", s.ShiftP50Ms, s.ShiftP95Ms, s.ShiftP99Ms)
		promStr := MissingValue
		if s.PromPreP50Ms != nil && s.PromPreP99Ms != nil {
			promStr = fmt.Sprintf("%.3f / %.3f", *s.PromPreP50Ms, *s.PromPreP99Ms)
		}
		sb.WriteString(fmt.Sprintf("| %s | %d | %s | %s | %s | %s | %s |\n",
			s.Variant, s.TargetRate, s.BackendDelay, dStr, gStr, shiftStr, promStr))
	}
	return sb.String()
}

// RenderScenariosTable renders scenario-specific S2..S7 analytical tables from collected runs.
func RenderScenariosTable(runs []RunArtifact) string {
	sorted := append([]RunArtifact(nil), runs...)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].Manifest.RunID < sorted[j].Manifest.RunID
	})

	var sb strings.Builder

	// S2 Quota Enforcement Table
	sb.WriteString("#### S2 Quota Enforcement Verdicts (`internal/quotacheck` bounds)\n\n")
	sb.WriteString("| Run ID | Algo | Replicas | Backend | Span | Offered | Admitted | Denied (429) | Bounds `[Min, Max]` | Verdict |\n")
	sb.WriteString("| --- | --- | ---: | --- | ---: | ---: | ---: | ---: | --- | --- |\n")
	s2Count := 0
	for _, r := range sorted {
		if r.Validity.Status == VerdictSmoke || !strings.Contains(strings.ToLower(r.Manifest.Scenario), "enforce") {
			continue
		}
		span := r.MeasureDuration
		if span <= 0 {
			span = 20 * time.Second
		}
		algo := r.Manifest.LimiterAlgorithm
		if algo == "" {
			algo = "token_bucket"
		}
		burst := 100
		if strings.Contains(algo, "sliding") {
			burst = 0
		}
		ev := EvaluateEnforcement(algo, 200, burst, time.Second, span, r.Statuses.Status2xx, r.Statuses.Status429)
		verdict := "PASS"
		if !ev.Pass {
			verdict = "FAIL (" + ev.Reason + ")"
		}
		if r.Validity.Dirty {
			verdict += "+DIRTY"
		}
		sb.WriteString(fmt.Sprintf("| `%s` | %s | %d | %s | %s | %d | %d | %d | [%d, %d] | %s |\n",
			r.Manifest.RunID, algo, r.Manifest.Replicas, r.Manifest.LimiterBackend, span,
			ev.Offered, ev.Admitted, ev.Denied, ev.MinExpected, ev.UpperBound, verdict))
		s2Count++
	}
	if s2Count == 0 {
		sb.WriteString("| *(none)* | — | — | — | — | — | — | — | — | — |\n")
	}

	// S3/S7 Ramp & Scaling Stages
	sb.WriteString("\n#### S3 Stress Ramp & S7 Replica Scaling Stages\n\n")
	sb.WriteString("| Run ID | Scenario | Replicas | Stage Breakdown (`stage: reqs, fail%, p99ms`) | Verdict |\n")
	sb.WriteString("| --- | --- | ---: | --- | --- |\n")
	s37Count := 0
	for _, r := range sorted {
		if r.Validity.Status == VerdictSmoke {
			continue
		}
		sc := strings.ToLower(r.Manifest.Scenario)
		if !strings.Contains(sc, "stress") && !strings.Contains(sc, "scale") {
			continue
		}
		var stages []string
		for k := range r.StageLatency {
			stages = append(stages, k)
		}
		sort.Strings(stages)
		var parts []string
		for _, st := range stages {
			ls := r.StageLatency[st]
			parts = append(parts, fmt.Sprintf("%s: n=%d fail=%.2f%% p99=%.2fms", st, r.StageCounts[st], r.StageFailRates[st]*100, ls.P99))
		}
		stageSummary := MissingValue
		if len(parts) > 0 {
			stageSummary = strings.Join(parts, "; ")
		}
		sb.WriteString(fmt.Sprintf("| `%s` | %s | %d | %s | %s |\n",
			r.Manifest.RunID, r.Manifest.Scenario, r.Manifest.Replicas, stageSummary, FormatVerdictLabel(r.Validity)))
		s37Count++
	}
	if s37Count == 0 {
		sb.WriteString("| *(none)* | — | — | — | — |\n")
	}

	// S4 Spike Table
	sb.WriteString("\n#### S4 Spike Protection & Recovery\n\n")
	sb.WriteString("| Run ID | Config | Shed 503 | Other Err | Pre-Spike p99 | Spike p99 | Recovery Stages (`p99`) | Verdict |\n")
	sb.WriteString("| --- | --- | ---: | ---: | ---: | ---: | --- | --- |\n")
	s4Count := 0
	for _, r := range sorted {
		if r.Validity.Status == VerdictSmoke || !strings.Contains(strings.ToLower(r.Manifest.Scenario), "spike") {
			continue
		}
		preP99 := MissingValue
		if ls, ok := r.StageLatency["pre_spike"]; ok {
			preP99 = fmt.Sprintf("%.2f ms", ls.P99)
		}
		spkP99 := MissingValue
		if ls, ok := r.StageLatency["spike"]; ok {
			spkP99 = fmt.Sprintf("%.2f ms", ls.P99)
		}
		var recParts []string
		for _, k := range []string{"rec_0_15s", "rec_15_30s", "rec_30_45s"} {
			if ls, ok := r.StageLatency[k]; ok {
				recParts = append(recParts, fmt.Sprintf("%s=%.2fms", k, ls.P99))
			}
		}
		recStr := MissingValue
		if len(recParts) > 0 {
			recStr = strings.Join(recParts, ", ")
		}
		sb.WriteString(fmt.Sprintf("| `%s` | %s | %d | %d | %s | %s | %s | %s |\n",
			r.Manifest.RunID, r.Manifest.Variant, r.Statuses.Status503Shed,
			r.Statuses.Status503Other+r.Statuses.StatusOtherNon2xx+r.Statuses.TransportErrors,
			preP99, spkP99, recStr, FormatVerdictLabel(r.Validity)))
		s4Count++
	}
	if s4Count == 0 {
		sb.WriteString("| *(none)* | — | — | — | — | — | — | — |\n")
	}

	// S5 Soak Slopes Table
	sb.WriteString("\n#### S5 Soak Least-Squares Slopes\n\n")
	sb.WriteString("| Run ID | Duration | Prom Goroutines Slope (`/hr`) | pprof Goroutines Slope (`/hr`) | Heap InUse Slope (`MiB/hr`) | RSS Slope (`MiB/hr`) | Open FDs Slope (`/hr`) | Verdict |\n")
	sb.WriteString("| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |\n")
	s5Count := 0
	fmtPtr := func(p *float64, suffix string) string {
		if p == nil {
			return MissingValue
		}
		return fmt.Sprintf("%+.3f%s", *p, suffix)
	}
	for _, r := range sorted {
		if r.Validity.Status == VerdictSmoke || !strings.Contains(strings.ToLower(r.Manifest.Scenario), "soak") {
			continue
		}
		sb.WriteString(fmt.Sprintf("| `%s` | %s | %s | %s | %s | %s | %s | %s |\n",
			r.Manifest.RunID, r.Manifest.MeasureDuration,
			fmtPtr(r.Prom.GoroutinesSlopeHr, "/hr"),
			fmtPtr(r.Prom.PprofGorSlopeHr, "/hr"),
			fmtPtr(r.Prom.HeapInUseSlopeMiBHr, " MiB/hr"),
			fmtPtr(r.Prom.RSSSlopeMiBHr, " MiB/hr"),
			fmtPtr(r.Prom.OpenFDsSlopeHr, "/hr"),
			FormatVerdictLabel(r.Validity)))
		s5Count++
	}
	if s5Count == 0 {
		sb.WriteString("| *(none)* | — | — | — | — | — | — | — |\n")
	}

	// S6 Redis Contention Table
	sb.WriteString("\n#### S6 Redis Contention & Connection Pool Behavior\n\n")
	sb.WriteString("| Run ID | Mix / Algo / Replicas | Achieved RPS | p50 / p95 / p99 (ms) | Redis ops/s (`usec/call`) | Redis CPU | Pool Hits / Misses / Timeouts |\n")
	sb.WriteString("| --- | --- | ---: | --- | ---: | --- | --- |\n")
	s6Count := 0
	for _, r := range sorted {
		if r.Validity.Status == VerdictSmoke || !strings.Contains(strings.ToLower(r.Manifest.Scenario), "contention") {
			continue
		}
		redisOps := MissingValue
		if r.Redis.Present {
			redisOps = fmt.Sprintf("%.0f (%.1fus)", r.Redis.OpsPerSec, r.Redis.UsecPerCall)
		}
		poolStr := MissingValue
		if r.Prom.PoolHits != nil && r.Prom.PoolMisses != nil && r.Prom.PoolTimeouts != nil {
			poolStr = fmt.Sprintf("%d / %d / %d", *r.Prom.PoolHits, *r.Prom.PoolMisses, *r.Prom.PoolTimeouts)
		}
		sb.WriteString(fmt.Sprintf("| `%s` | %s | %.2f | %.2f / %.2f / %.2f | %s | %s | %s |\n",
			r.Manifest.RunID, r.Manifest.Variant, r.AchievedRPS,
			r.Latency.P50, r.Latency.P95, r.Latency.P99,
			redisOps, fmtCPUOfAlloc(r.Resources["redis"]), poolStr))
		s6Count++
	}
	if s6Count == 0 {
		sb.WriteString("| *(none)* | — | — | — | — | — | — |\n")
	}

	return sb.String()
}

// ReplaceMarkedSection deterministically replaces content between
// `<!-- benchreport:begin id=<id> -->` and `<!-- benchreport:end -->` in doc.
func ReplaceMarkedSection(doc, id, body string) (string, error) {
	beginMarker := fmt.Sprintf("<!-- benchreport:begin id=%s -->", id)
	endMarker := "<!-- benchreport:end -->"
	start := strings.Index(doc, beginMarker)
	if start < 0 {
		return "", fmt.Errorf("marker %q not found", beginMarker)
	}
	afterBegin := start + len(beginMarker)
	relEnd := strings.Index(doc[afterBegin:], endMarker)
	if relEnd < 0 {
		return "", fmt.Errorf("closing marker %q not found after %q", endMarker, beginMarker)
	}
	end := afterBegin + relEnd
	var sb strings.Builder
	sb.WriteString(doc[:afterBegin])
	sb.WriteString("\n")
	sb.WriteString(strings.TrimRight(body, "\r\n"))
	sb.WriteString("\n")
	sb.WriteString(doc[end:])
	return sb.String(), nil
}

// UpdateBenchmarksFile updates all benchreport marker blocks inside path.
func UpdateBenchmarksFile(path string, sections map[string]string) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	updated := string(raw)
	keys := make([]string, 0, len(sections))
	for k := range sections {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, id := range keys {
		next, err := ReplaceMarkedSection(updated, id, sections[id])
		if err != nil {
			return err
		}
		updated = next
	}
	return os.WriteFile(path, []byte(updated), 0o644)
}
