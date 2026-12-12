package benchreport

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/quotacheck"
)

func is429ExpectedScenario(sc string) bool {
	s := strings.ToLower(sc)
	return strings.Contains(s, "enforce") || strings.Contains(s, "s2")
}

func isShedExpectedScenario(sc string) bool {
	s := strings.ToLower(sc)
	return strings.Contains(s, "stress") || strings.Contains(s, "spike") ||
		strings.Contains(s, "scale") || strings.Contains(s, "s3") ||
		strings.Contains(s, "s4") || strings.Contains(s, "s7") ||
		strings.Contains(s, "calibrate_gateway") || strings.Contains(s, "s0_gateway")
}

// computeErrorRate implements Design Rule 8:
// - General runs: non-2xx responses excluding policy 429, plus transport errors, divided by attempted requests.
// - Spike / stress runs: non-2xx responses excluding BOTH policy 429 and shed 503s, plus transport errors, divided by attempted.
func computeErrorRate(scenario string, st StatusBreakdown) float64 {
	if st.Attempted <= 0 {
		return 0
	}
	errs := st.Status503Other + st.StatusOtherNon2xx + st.TransportErrors
	if !isShedExpectedScenario(scenario) {
		errs += st.Status503Shed
	}
	return float64(errs) / float64(st.Attempted)
}

// EvaluateValidity applies all pre-registered Rule 4 validity checks.
func EvaluateValidity(art RunArtifact) RunValidity {
	v := RunValidity{
		Status: VerdictValid,
		Dirty:  art.HasManifest && art.Manifest.GitDirty,
	}

	if art.HasManifest && art.Manifest.Smoke {
		v.Status = VerdictSmoke
		v.Reasons = append(v.Reasons, "smoke run (excluded from benchmark tables)")
		return v
	}

	if !art.HasManifest {
		v.Status = VerdictInvalid
		v.Reasons = append(v.Reasons, "missing or invalid manifest.json")
	}
	if !art.HasSummary {
		v.Status = VerdictInvalid
		v.Reasons = append(v.Reasons, "missing or invalid summary.json")
	}

	for role, res := range art.Resources {
		if res.OOMKilled {
			v.Status = VerdictInvalid
			v.Reasons = append(v.Reasons, fmt.Sprintf("container %s OOMKilled", role))
		}
		if res.Restarts > 0 {
			v.Status = VerdictInvalid
			v.Reasons = append(v.Reasons, fmt.Sprintf("container %s restarted %d times", role, res.Restarts))
		}
	}

	if !is429ExpectedScenario(art.Manifest.Scenario) && art.Statuses.Status429 > 0 {
		v.Status = VerdictInvalid
		v.Reasons = append(v.Reasons, fmt.Sprintf("unexpected 429 responses (%d) in non-binding scenario", art.Statuses.Status429))
	}

	if !isShedExpectedScenario(art.Manifest.Scenario) {
		nonPolicyErrs := art.Statuses.Status503Shed + art.Statuses.Status503Other + art.Statuses.StatusOtherNon2xx + art.Statuses.TransportErrors
		if nonPolicyErrs > 0 {
			v.Status = VerdictInvalid
			v.Reasons = append(v.Reasons, fmt.Sprintf("unexpected non-2xx/transport responses (%d)", nonPolicyErrs))
		}
	}

	// Rig-limited checks apply if run isn't already structurally invalid for missing/crash/non-2xx reasons;
	// if both occur, keep Status=INVALID if crashed/missing, otherwise RIG-LIMITED, and preserve all reasons.
	rigLimited := false
	if art.HasDroppedMetric && art.DroppedIterations > 0 {
		rigLimited = true
		v.Reasons = append(v.Reasons, fmt.Sprintf("dropped_iterations=%d (>0)", art.DroppedIterations))
	}
	if k6Res, ok := art.Resources["k6"]; ok && k6Res.Present && k6Res.PeakCPUOfAlloc >= CPUAllocationConventionThreshold {
		rigLimited = true
		v.Reasons = append(v.Reasons, fmt.Sprintf("k6 CPU %.1f%% >= %.0f%% of allocation", k6Res.PeakCPUOfAlloc, CPUAllocationConventionThreshold))
	}
	if beRes, ok := art.Resources["backend"]; ok && beRes.Present && beRes.PeakCPUOfAlloc >= CPUAllocationConventionThreshold {
		rigLimited = true
		v.Reasons = append(v.Reasons, fmt.Sprintf("backend CPU %.1f%% >= %.0f%% of allocation", beRes.PeakCPUOfAlloc, CPUAllocationConventionThreshold))
	}

	if rigLimited && v.Status == VerdictValid {
		v.Status = VerdictRigLimited
	}
	return v
}

// MedianFloat returns the exact median of a non-empty float64 slice without mutating the caller's slice.
func MedianFloat(vals []float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	cp := append([]float64(nil), vals...)
	sort.Float64s(cp)
	mid := len(cp) / 2
	if len(cp)%2 == 1 {
		return cp[mid]
	}
	return (cp[mid-1] + cp[mid]) / 2.0
}

func minMaxFloat(vals []float64) (float64, float64) {
	if len(vals) == 0 {
		return 0, 0
	}
	mn, mx := vals[0], vals[0]
	for _, v := range vals[1:] {
		if v < mn {
			mn = v
		}
		if v > mx {
			mx = v
		}
	}
	return mn, mx
}

// LinearRegressionSlope computes least-squares slope dy/dx over aligned observations.
func LinearRegressionSlope(xs, ys []float64) float64 {
	if len(xs) != len(ys) || len(xs) < 2 {
		return 0
	}
	var sumX, sumY float64
	n := float64(len(xs))
	for i := range xs {
		sumX += xs[i]
		sumY += ys[i]
	}
	meanX := sumX / n
	meanY := sumY / n
	var num, den float64
	for i := range xs {
		dx := xs[i] - meanX
		num += dx * (ys[i] - meanY)
		den += dx * dx
	}
	if den == 0 {
		return 0
	}
	return num / den
}

func summarizeArm(arm string, runs []RunArtifact) ArmSummary {
	out := ArmSummary{Arm: arm, Reps: len(runs)}
	for _, r := range runs {
		if r.Latency.Present {
			out.P50Vals = append(out.P50Vals, r.Latency.P50)
			out.P95Vals = append(out.P95Vals, r.Latency.P95)
			out.P99Vals = append(out.P99Vals, r.Latency.P99)
		}
	}
	out.P50Med = MedianFloat(out.P50Vals)
	out.P50Min, out.P50Max = minMaxFloat(out.P50Vals)
	out.P95Med = MedianFloat(out.P95Vals)
	out.P95Min, out.P95Max = minMaxFloat(out.P95Vals)
	out.P99Med = MedianFloat(out.P99Vals)
	out.P99Min, out.P99Max = minMaxFloat(out.P99Vals)
	return out
}

// ComputeShifts groups interleaved direct/gateway S1 runs by (Variant, TargetRate, BackendDelay)
// and computes median percentile shifts (Gateway median minus Direct median).
func ComputeShifts(runs []RunArtifact, includeInvalid bool) []ShiftReport {
	type key struct {
		variant string
		rate    int
		delay   string
	}
	type pair struct {
		direct  []RunArtifact
		gateway []RunArtifact
	}
	groups := make(map[key]*pair)
	var keys []key

	for _, r := range runs {
		if r.Validity.Status == VerdictSmoke {
			continue
		}
		if !includeInvalid && (r.Validity.Status != VerdictValid || r.Validity.Dirty) {
			continue
		}
		if !strings.Contains(strings.ToLower(r.Manifest.Scenario), "overhead") &&
			!strings.Contains(strings.ToLower(r.Manifest.Scenario), "s1") {
			continue
		}
		k := key{
			variant: r.Manifest.Variant,
			rate:    r.Manifest.TargetRate,
			delay:   r.Manifest.BackendDelay,
		}
		p := groups[k]
		if p == nil {
			p = &pair{}
			groups[k] = p
			keys = append(keys, k)
		}
		if strings.EqualFold(r.Manifest.Arm, "direct") {
			p.direct = append(p.direct, r)
		} else {
			p.gateway = append(p.gateway, r)
		}
	}

	sort.Slice(keys, func(i, j int) bool {
		if keys[i].variant != keys[j].variant {
			return keys[i].variant < keys[j].variant
		}
		if keys[i].delay != keys[j].delay {
			return keys[i].delay < keys[j].delay
		}
		return keys[i].rate < keys[j].rate
	})

	reports := make([]ShiftReport, 0, len(keys))
	for _, k := range keys {
		p := groups[k]
		if len(p.direct) == 0 || len(p.gateway) == 0 {
			continue
		}
		dSum := summarizeArm("direct", p.direct)
		gSum := summarizeArm("gateway", p.gateway)
		sr := ShiftReport{
			Variant:      k.variant,
			TargetRate:   k.rate,
			BackendDelay: k.delay,
			Direct:       dSum,
			Gateway:      gSum,
			ShiftP50Ms:   gSum.P50Med - dSum.P50Med,
			ShiftP95Ms:   gSum.P95Med - dSum.P95Med,
			ShiftP99Ms:   gSum.P99Med - dSum.P99Med,
		}
		var prom50, prom99 []float64
		for _, gr := range p.gateway {
			if gr.Prom.PreUpstreamP50Ms != nil {
				prom50 = append(prom50, *gr.Prom.PreUpstreamP50Ms)
			}
			if gr.Prom.PreUpstreamP99Ms != nil {
				prom99 = append(prom99, *gr.Prom.PreUpstreamP99Ms)
			}
		}
		if len(prom50) > 0 {
			v := MedianFloat(prom50)
			sr.PromPreP50Ms = &v
		}
		if len(prom99) > 0 {
			v := MedianFloat(prom99)
			sr.PromPreP99Ms = &v
		}
		reports = append(reports, sr)
	}
	return reports
}

// EvaluateEnforcement checks whole-run S2 distributed quota adherence using internal/quotacheck bounds.
func EvaluateEnforcement(
	algo string,
	limit int,
	burst int,
	per time.Duration,
	span time.Duration,
	admitted int64,
	denied int64,
) EnforcementVerdict {
	v := EnforcementVerdict{
		Algorithm: algo,
		Limit:     limit,
		Burst:     burst,
		Per:       per,
		Span:      span,
		Offered:   admitted + denied,
		Admitted:  admitted,
		Denied:    denied,
	}

	switch strings.ToLower(algo) {
	case "tb", "token_bucket":
		v.UpperBound = quotacheck.TokenBucketBound(burst, limit, per, span)
		v.MinExpected = quotacheck.TokenBucketMinExpected(burst, limit, per, span, quotacheck.DefaultMinAdmitRatio)
	case "swl", "sliding_window":
		v.UpperBound = quotacheck.SlidingWindowBound(limit, per, span)
		v.MinExpected = quotacheck.SlidingWindowMinExpected(limit, per, span, quotacheck.DefaultMinAdmitRatio)
	default:
		v.Reason = fmt.Sprintf("unsupported algorithm %q", algo)
		return v
	}

	if v.Admitted > int64(v.UpperBound) {
		v.Pass = false
		v.Reason = fmt.Sprintf("over-admission: admitted=%d > upper_bound=%d", v.Admitted, v.UpperBound)
		return v
	}
	if v.Admitted < int64(v.MinExpected) {
		v.Pass = false
		v.Reason = fmt.Sprintf("under-admission: admitted=%d < min_expected=%d", v.Admitted, v.MinExpected)
		return v
	}
	v.Pass = true
	v.Reason = fmt.Sprintf("within [%d, %d]", v.MinExpected, v.UpperBound)
	return v
}

func parseStageTarget(label string) int {
	for _, prefix := range []string{"r_", "pct_"} {
		if strings.HasPrefix(label, prefix) {
			if n, err := strconv.Atoi(strings.TrimPrefix(label, prefix)); err == nil {
				return n
			}
		}
	}
	return 0
}

// EvaluateCalibration derives rates.json from S0a/S0b/S0c runs without exaggerating headroom.
func EvaluateCalibration(runs []RunArtifact) RatesFile {
	out := RatesFile{
		GeneratedAtUTC:     time.Now().UTC().Format(time.RFC3339),
		CalibrationVerdict: "incomplete calibration data",
		Bottleneck:         "unknown",
	}

	var beMax, k6Max, gwSat int
	var k6Limited, beLimited bool

	for _, r := range runs {
		if r.Validity.Status == VerdictSmoke {
			continue
		}
		sc := strings.ToLower(r.Manifest.Scenario)
		switch {
		case strings.Contains(sc, "backend_closed"):
			if r.AchievedRPS > 0 {
				beMax = int(math.Round(r.AchievedRPS))
			}
		case strings.Contains(sc, "open_ceiling") || strings.Contains(sc, "k6"):
			var stageRates []int
			for st := range r.StageLatency {
				if tr := parseStageTarget(st); tr > 0 {
					stageRates = append(stageRates, tr)
				}
			}
			sort.Ints(stageRates)
			if len(stageRates) > 0 {
				k6Max = stageRates[len(stageRates)-1]
			} else if r.AchievedRPS > 0 {
				k6Max = int(math.Round(r.AchievedRPS))
			}
			if k6Res, ok := r.Resources["k6"]; ok && k6Res.PeakCPUOfAlloc >= CPUAllocationConventionThreshold {
				k6Limited = true
			}
		case strings.Contains(sc, "gateway_full") || strings.Contains(sc, "s0c"):
			var stageRates []int
			for st := range r.StageLatency {
				if tr := parseStageTarget(st); tr > 0 {
					stageRates = append(stageRates, tr)
				}
			}
			sort.Ints(stageRates)
			baselineP99 := 0.0
			for i, tr := range stageRates {
				lbl := fmt.Sprintf("r_%d", tr)
				ls := r.StageLatency[lbl]
				fr := r.StageFailRates[lbl]
				if i == 0 {
					baselineP99 = ls.P99
				}
				knee := fr > 0.01 || (baselineP99 > 0 && ls.P99 > 5*baselineP99)
				if !knee && tr > gwSat {
					gwSat = tr
				}
				if knee {
					break
				}
			}
			if gwSat == 0 && r.AchievedRPS > 0 {
				gwSat = int(math.Round(r.AchievedRPS))
			}
			if beRes, ok := r.Resources["backend"]; ok && beRes.PeakCPUOfAlloc >= CPUAllocationConventionThreshold {
				beLimited = true
			}
			if k6Res, ok := r.Resources["k6"]; ok && k6Res.PeakCPUOfAlloc >= CPUAllocationConventionThreshold {
				k6Limited = true
			}
		}
	}

	out.RBackendMax = beMax
	out.RK6Max = k6Max
	out.RGWSat = gwSat

	rSat := gwSat
	switch {
	case k6Limited:
		out.Bottleneck = "k6_generator"
		out.CalibrationVerdict = "k6 generator saturated first (<70% CPU rule violated); gateway capacity not reached"
	case beLimited:
		out.Bottleneck = "mockbackend"
		out.CalibrationVerdict = "backend saturated first (<70% CPU rule violated); gateway capacity not reached"
	case gwSat > 0:
		out.Bottleneck = "gateway"
		out.CalibrationVerdict = "gateway knee reached while backend and k6 remained below 70% CPU convention"
	}

	out.RSat = rSat
	out.R25 = int(math.Round(float64(rSat) * 0.25))
	out.R50 = int(math.Round(float64(rSat) * 0.50))
	out.R75 = int(math.Round(float64(rSat) * 0.75))
	return out
}
