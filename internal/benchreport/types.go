// Package benchreport parses k6 load-test artifacts, enforces pre-registered run validity
// rules, computes percentile shifts and quota bounds, and renders reproducible Markdown reports.
package benchreport

import "time"

// VerdictStatus classifies a load-test run against the pre-registered validity rules.
type VerdictStatus string

const (
	VerdictValid      VerdictStatus = "VALID"
	VerdictRigLimited VerdictStatus = "RIG-LIMITED"
	VerdictInvalid    VerdictStatus = "INVALID"
	VerdictSmoke      VerdictStatus = "SMOKE"
)

// CPUAllocationConventionThreshold is the conservative 70% CPU cap convention documented in
// docs/LOADTEST.md (Rule 4: chosen heuristically, not empirically derived).
const CPUAllocationConventionThreshold = 70.0

// MissingValue is rendered whenever an artifact or metric was not collected (never interpolated).
const MissingValue = "not collected"

// Manifest captures run provenance and configuration recorded by scripts/loadtest/run_scenario.sh.
type Manifest struct {
	RunID             string            `json:"run_id"`
	Scenario          string            `json:"scenario"`
	ScenarioFile      string            `json:"scenario_file"`
	Variant           string            `json:"variant"`
	Arm               string            `json:"arm"`
	Smoke             bool              `json:"smoke"`
	GitCommit         string            `json:"git_commit"`
	GitDirty          bool              `json:"git_dirty"`
	GoVersion         string            `json:"go_version"`
	K6Version         string            `json:"k6_version"`
	K6Mode            string            `json:"k6_mode"`
	DockerVersion     string            `json:"docker_version"`
	ComposeVersion    string            `json:"compose_version"`
	Platform          string            `json:"platform"`
	HostCPUModel      string            `json:"host_cpu_model"`
	HostPhysicalCores int               `json:"host_physical_cores"`
	HostLogicalCPUs   int               `json:"host_logical_cpus"`
	HostRAMMB         int               `json:"host_ram_mb"`
	Replicas          int               `json:"replicas"`
	BackendInstances  int               `json:"backend_instances"`
	LimiterBackend    string            `json:"limiter_backend"`
	LimiterAlgorithm  string            `json:"limiter_algorithm"`
	TargetRate        int               `json:"target_rate"`
	BackendDelay      string            `json:"backend_delay"`
	PayloadSizeBytes  int               `json:"payload_size_bytes"`
	WarmupDuration    string            `json:"warmup_duration"`
	MeasureDuration   string            `json:"measure_duration"`
	StartTimeUTC      string            `json:"start_time_utc"`
	MeasureStartUTC   string            `json:"measure_start_time_utc"`
	EndTimeUTC        string            `json:"end_time_utc"`
	K6ExitCode        int               `json:"k6_exit_code"`
	Limits            ResourceLimits    `json:"limits"`
	Env               map[string]string `json:"env"`
}

// ResourceLimits captures Compose CPU and memory allocations recorded in manifest.json.
type ResourceLimits struct {
	GatewayCPUs    string `json:"gateway_cpus"`
	GatewayMem     string `json:"gateway_mem"`
	BackendCPUs    string `json:"backend_cpus"`
	BackendMem     string `json:"backend_mem"`
	RedisCPUs      string `json:"redis_cpus"`
	RedisMem       string `json:"redis_mem"`
	K6CPUs         string `json:"k6_cpus"`
	K6Mem          string `json:"k6_mem"`
	PrometheusCPUs string `json:"prometheus_cpus"`
	PrometheusMem  string `json:"prometheus_mem"`
}

// LatencyStats summarizes millisecond distribution percentiles.
type LatencyStats struct {
	Present bool
	Min     float64
	Avg     float64
	P50     float64
	P90     float64
	P95     float64
	P99     float64
	Max     float64
}

// StatusBreakdown holds unfiltered HTTP & error-code counts recorded during measurement.
type StatusBreakdown struct {
	Attempted         int64
	Status2xx         int64
	Status429         int64
	Status503Shed     int64
	Status503Other    int64
	StatusOtherNon2xx int64
	TransportErrors   int64
	ErrRateLimit      int64
	ErrOverloaded     int64
	ErrPoolOverloaded int64
	ErrQueueTimeout   int64
	ErrCircuitOpen    int64
	ErrBadGateway     int64
	ErrGatewayTimeout int64
	ErrLimiterUnavail int64
	ErrOther          int64
}

// ServiceResource summarizes sampled CPU and memory usage for one container role.
type ServiceResource struct {
	Present        bool
	Samples        int
	AllocatedCPUs  float64
	PeakCPUPctRaw  float64
	AvgCPUPctRaw   float64
	PeakCPUOfAlloc float64 // PeakCPUPctRaw / AllocatedCPUs (when AllocatedCPUs > 0)
	AvgCPUOfAlloc  float64
	PeakMemBytes   uint64
	Restarts       int
	OOMKilled      bool
}

// RedisStats captures pre/post INFO delta metrics from redis_before.txt / redis_after.txt.
type RedisStats struct {
	Present       bool
	DeltaCommands int64
	OpsPerSec     float64
	UsecPerCall   float64 // weighted average across evalsha / commands in delta
}

// PromSeriesStats summarizes Prometheus range query snapshots collected for a run.
type PromSeriesStats struct {
	Available           bool
	PreUpstreamP50Ms    *float64
	PreUpstreamP99Ms    *float64
	GatewayCPURateMax   *float64
	GoroutinesStart     *float64
	GoroutinesEnd       *float64
	GoroutinesSlopeHr   *float64
	PprofGorStart       *float64
	PprofGorEnd         *float64
	PprofGorSlopeHr     *float64
	HeapInUseSlopeMiBHr *float64
	RSSSlopeMiBHr       *float64
	OpenFDsSlopeHr      *float64
	PoolHits            *int64
	PoolMisses          *int64
	PoolTimeouts        *int64
}

// RunValidity summarizes the Rule 4 verdict and every triggered reason.
type RunValidity struct {
	Status  VerdictStatus
	Dirty   bool
	Reasons []string
}

// RunArtifact aggregates all parsed data and verdict for a single run directory.
type RunArtifact struct {
	Dir               string
	Manifest          Manifest
	HasManifest       bool
	HasSummary        bool
	MeasureDuration   time.Duration
	VUsMax            int
	DroppedIterations int64
	HasDroppedMetric  bool
	AchievedRPS       float64
	Latency           LatencyStats
	StageLatency      map[string]LatencyStats
	StageCounts       map[string]int64
	StageFailRates    map[string]float64
	Statuses          StatusBreakdown
	ErrorRate         float64
	Resources         map[string]ServiceResource
	Redis             RedisStats
	Prom              PromSeriesStats
	Validity          RunValidity
}

// ArmSummary captures per-repetition metrics and median/[min, max] across interleaved reps.
type ArmSummary struct {
	Arm     string
	Reps    int
	P50Vals []float64
	P95Vals []float64
	P99Vals []float64
	P50Med  float64
	P50Min  float64
	P50Max  float64
	P95Med  float64
	P95Min  float64
	P95Max  float64
	P99Med  float64
	P99Min  float64
	P99Max  float64
}

// ShiftReport compares matched DIRECT and GATEWAY interleaved runs using percentile medians.
type ShiftReport struct {
	Variant      string
	TargetRate   int
	BackendDelay string
	Direct       ArmSummary
	Gateway      ArmSummary
	ShiftP50Ms   float64
	ShiftP95Ms   float64
	ShiftP99Ms   float64
	PromPreP50Ms *float64
	PromPreP99Ms *float64
	ValidityNote string
}

// EnforcementVerdict evaluates S2 distributed quota adherence via internal/quotacheck bounds.
type EnforcementVerdict struct {
	Algorithm   string
	Limit       int
	Burst       int
	Per         time.Duration
	Span        time.Duration
	Offered     int64
	Admitted    int64
	Denied      int64
	UpperBound  int
	MinExpected int
	Pass        bool
	Reason      string
}

// RatesFile is the generated loadtest/rates.json produced by Stage 2 calibration (Rule 7).
type RatesFile struct {
	GeneratedAtUTC     string `json:"generated_at_utc"`
	CalibrationVerdict string `json:"calibration_verdict"`
	Bottleneck         string `json:"bottleneck"`
	RBackendMax        int    `json:"r_backend_max"`
	RK6Max             int    `json:"r_k6_max"`
	RGWSat             int    `json:"r_gw_sat"`
	RSat               int    `json:"r_sat"`
	R25                int    `json:"r_25"`
	R50                int    `json:"r_50"`
	R75                int    `json:"r_75"`
}
