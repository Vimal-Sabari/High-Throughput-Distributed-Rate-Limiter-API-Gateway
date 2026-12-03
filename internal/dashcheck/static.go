// Package dashcheck validates Grafana dashboards and Prometheus alert rules statically
// against live metrics.Registry definitions and optionally evaluates queries against Prometheus.
//
// Scope of static validation: CheckExprTokens is a targeted PromQL identifier/label typo catcher
// rather than a full PromQL parser; pair it with `promtool check rules` and `dashcheck -live`
// for complete syntax and evaluation checks.
package dashcheck

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"

	dto "github.com/prometheus/client_model/go"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/metrics"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/reqinfo"
)

// MaxDashboardPanels is the maximum panels allowed per dashboard to keep pages focused.
const MaxDashboardPanels = 12

// MaxAlertRules is the maximum starter alert rules allowed in alerts.yml.
const MaxAlertRules = 8

// Dashboard mirrors the provisioned Grafana dashboard JSON structure checked by dashcheck.
type Dashboard struct {
	ID         any    `json:"id"`
	UID        string `json:"uid"`
	Title      string `json:"title"`
	Templating struct {
		List []TemplateVar `json:"list"`
	} `json:"templating"`
	Panels []Panel `json:"panels"`
}

// TemplateVar captures Grafana dashboard template variable metadata.
type TemplateVar struct {
	Name       string        `json:"name"`
	Query      any           `json:"query"`
	Datasource DatasourceRef `json:"datasource"`
}

// DatasourceRef identifies a Grafana panel or template variable datasource.
type DatasourceRef struct {
	Type string `json:"type"`
	UID  string `json:"uid"`
}

// Panel represents a single visualization panel in a Grafana dashboard.
type Panel struct {
	ID          int           `json:"id"`
	Title       string        `json:"title"`
	Description string        `json:"description"`
	Datasource  DatasourceRef `json:"datasource"`
	FieldConfig struct {
		Defaults struct {
			Unit string `json:"unit"`
		} `json:"defaults"`
	} `json:"fieldConfig"`
	Targets []Target `json:"targets"`
}

// Target represents a PromQL query target inside a Grafana panel.
type Target struct {
	RefID string `json:"refId"`
	Expr  string `json:"expr"`
}

// AlertRule represents a parsed rule from deployments/prometheus/alerts.yml.
type AlertRule struct {
	Name       string
	Expr       string
	For        string
	RunbookURL string
}

// KnownMetricCatalog maps valid Prometheus metric names to their allowed label sets.
type KnownMetricCatalog map[string]map[string]struct{}

// DefaultCatalog builds a live isolated metrics.Registry with all collectors and sample emissions,
// gathers its descriptors via Prometheus, and merges the small explicit redis_exporter allow-list.
func DefaultCatalog() (KnownMetricCatalog, error) {
	snapVal := metrics.SnapshotView{
		RouteCount: 1,
		PoolCount:  1,
		Pools: []metrics.PoolView{
			{
				Name: "backend",
				Instances: []metrics.InstanceView{
					{
						URL:                   "http://127.0.0.1:9000",
						Healthy:               true,
						BreakerState:          0,
						BreakerTrips:          1,
						BreakerRejections:     1,
						BreakerHalfOpenProbes: 1,
					},
				},
				HasBulkhead: true,
				Bulkhead: metrics.OverloadView{
					InFlight: 1, Queued: 0, Shed: 0, QueueTimeouts: 0, CanceledInQueue: 0, Limit: 10,
				},
			},
		},
	}

	reg := metrics.New(metrics.Options{
		Version:          "dashcheck",
		SnapshotFn:       func() metrics.SnapshotView { return snapVal },
		GlobalOverloadFn: func() metrics.OverloadView { return metrics.OverloadView{InFlight: 1, Limit: 10} },
		ConnectionsFn:    func() (int64, int) { return 1, 100 },
		RedisEnabled:     true,
		DetectorFn:       func() metrics.DetectorView { return metrics.DetectorView{Healthy: true} },
		RedisPoolFn:      func() metrics.RedisPoolView { return metrics.RedisPoolView{TotalConns: 1, IdleConns: 1} },
	})

	reg.IncInFlight()
	reg.DecInFlight()
	reg.IncPanic()
	reg.ObserveHTTPRequest("route", "GET", 200, 5*time.Millisecond, reqinfo.OutcomeProxied, true, time.Millisecond)
	reg.IncAccessLogSuppressed(reqinfo.OutcomeRateLimited)
	reg.ObserveUpstreamAttempt("backend", "2xx", true, 2*time.Millisecond)
	reg.IncUpstreamRetry("backend")
	reg.IncRetryBudgetExhausted("backend")
	reg.ObserveRateLimit("default", "allowed", "redis", time.Millisecond)
	reg.ObserveRedisOp("tb", "success", time.Millisecond)
	reg.ObserveConfigReload(true, time.Now())

	fams, err := reg.Gatherer().Gather()
	if err != nil {
		return nil, fmt.Errorf("dashcheck: gather metrics registry: %w", err)
	}

	cat := make(KnownMetricCatalog)
	addMetric := func(name string, labels []string) {
		set, ok := cat[name]
		if !ok {
			set = map[string]struct{}{
				"instance": {},
				"job":      {},
			}
			cat[name] = set
		}
		for _, l := range labels {
			set[l] = struct{}{}
		}
	}

	for _, mf := range fams {
		name := mf.GetName()
		var baseLabels []string
		for _, m := range mf.GetMetric() {
			for _, lp := range m.GetLabel() {
				baseLabels = append(baseLabels, lp.GetName())
			}
		}

		addMetric(name, baseLabels)
		switch mf.GetType() {
		case dto.MetricType_HISTOGRAM:
			addMetric(name+"_bucket", append(append([]string(nil), baseLabels...), "le"))
			addMetric(name+"_sum", baseLabels)
			addMetric(name+"_count", baseLabels)
		case dto.MetricType_SUMMARY:
			addMetric(name+"_sum", baseLabels)
			addMetric(name+"_count", append(append([]string(nil), baseLabels...), "quantile"))
		}
	}

	// Explicit bounded allow-list for third-party oliver006/redis_exporter container metrics.
	redisExporter := map[string][]string{
		"redis_up":                         nil,
		"redis_commands_total":             {"cmd"},
		"redis_connected_clients":          nil,
		"redis_memory_used_bytes":          nil,
		"redis_memory_max_bytes":           nil,
		"redis_evicted_keys_total":         nil,
		"redis_keyspace_hits_total":        {"db"},
		"redis_keyspace_misses_total":      {"db"},
		"redis_config_maxclients":          nil,
		"redis_rejected_connections_total": nil,
	}
	for name, labels := range redisExporter {
		addMetric(name, labels)
	}

	return cat, nil
}

// ValidateStatic validates all Grafana dashboards in dashboardsDir and alert rules in alertsPath
// against cat. If opsDocPath is non-empty, alert runbook anchors (#...) are verified against headings/anchors.
func ValidateStatic(dashboardsDir, alertsPath, opsDocPath string, cat KnownMetricCatalog) error {
	if cat == nil {
		var err error
		cat, err = DefaultCatalog()
		if err != nil {
			return err
		}
	}

	var errs []error
	files, err := filepath.Glob(filepath.Join(dashboardsDir, "*.json"))
	if err != nil {
		return fmt.Errorf("dashcheck: glob dashboards: %w", err)
	}
	sort.Strings(files)
	if len(files) == 0 {
		errs = append(errs, fmt.Errorf("dashcheck: no dashboard JSON files found in %s", dashboardsDir))
	}

	seenUIDs := make(map[string]string)
	for _, f := range files {
		if err := validateDashboardFile(f, seenUIDs, cat); err != nil {
			errs = append(errs, err)
		}
	}

	if alertsPath != "" {
		if err := validateAlertsFile(alertsPath, opsDocPath, cat); err != nil {
			errs = append(errs, err)
		}
	}

	return errors.Join(errs...)
}

func validateDashboardFile(path string, seenUIDs map[string]string, cat KnownMetricCatalog) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("%s: read file: %w", path, err)
	}
	var d Dashboard
	if err := json.Unmarshal(raw, &d); err != nil {
		return fmt.Errorf("%s: invalid json: %w", path, err)
	}

	base := filepath.Base(path)
	var errs []error
	if d.ID != nil {
		errs = append(errs, fmt.Errorf("%s: top-level id must be null for provisioned portability, got %v", base, d.ID))
	}
	if strings.TrimSpace(d.UID) == "" {
		errs = append(errs, fmt.Errorf("%s: uid is required", base))
	} else if prev, dup := seenUIDs[d.UID]; dup {
		errs = append(errs, fmt.Errorf("%s: duplicate dashboard uid %q (already used by %s)", base, d.UID, prev))
	} else {
		seenUIDs[d.UID] = base
	}
	if strings.TrimSpace(d.Title) == "" {
		errs = append(errs, fmt.Errorf("%s: title is required", base))
	}
	if len(d.Panels) == 0 {
		errs = append(errs, fmt.Errorf("%s: dashboard must define at least 1 panel", base))
	} else if len(d.Panels) > MaxDashboardPanels {
		errs = append(errs, fmt.Errorf("%s: has %d panels (max %d)", base, len(d.Panels), MaxDashboardPanels))
	}

	for _, tv := range d.Templating.List {
		if tv.Datasource.UID != "prometheus" {
			errs = append(errs, fmt.Errorf("%s: template var %q datasource uid = %q, want prometheus", base, tv.Name, tv.Datasource.UID))
		}
		if qStr, ok := tv.Query.(string); ok {
			if err := validateTemplateVarQuery(qStr, cat); err != nil {
				errs = append(errs, fmt.Errorf("%s: template var %q: %w", base, tv.Name, err))
			}
		}
	}

	for _, p := range d.Panels {
		if strings.TrimSpace(p.Title) == "" {
			errs = append(errs, fmt.Errorf("%s: panel %d missing title", base, p.ID))
		}
		if strings.TrimSpace(p.Description) == "" {
			errs = append(errs, fmt.Errorf("%s: panel %d (%q) missing description", base, p.ID, p.Title))
		}
		if strings.TrimSpace(p.FieldConfig.Defaults.Unit) == "" {
			errs = append(errs, fmt.Errorf("%s: panel %d (%q) missing fieldConfig.defaults.unit", base, p.ID, p.Title))
		}
		if p.Datasource.UID != "prometheus" {
			errs = append(errs, fmt.Errorf("%s: panel %d (%q) datasource uid = %q, want prometheus", base, p.ID, p.Title, p.Datasource.UID))
		}
		if len(p.Targets) == 0 {
			errs = append(errs, fmt.Errorf("%s: panel %d (%q) has no query targets", base, p.ID, p.Title))
		}
		if strings.Contains(strings.ToLower(p.Title), "gateway overhead") {
			errs = append(errs, fmt.Errorf("%s: panel %d (%q) must not claim derived gateway overhead", base, p.ID, p.Title))
		}
		for _, tgt := range p.Targets {
			if strings.TrimSpace(tgt.Expr) == "" {
				errs = append(errs, fmt.Errorf("%s: panel %d (%q) target %q has empty expr", base, p.ID, p.Title, tgt.RefID))
				continue
			}
			if strings.Contains(tgt.Expr, "gateway_http_request_duration_seconds") &&
				strings.Contains(tgt.Expr, "gateway_upstream_header_duration_seconds") {
				errs = append(errs, fmt.Errorf("%s: panel %d (%q) combines incompatible request vs upstream header durations", base, p.ID, p.Title))
			}
			if err := CheckExpr(tgt.Expr, cat); err != nil {
				errs = append(errs, fmt.Errorf("%s: panel %d (%q) target %s: %w", base, p.ID, p.Title, tgt.RefID, err))
			}
		}
	}

	return errors.Join(errs...)
}

var labelValuesRe = regexp.MustCompile(`label_values\s*\(\s*([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{[^}]*\})?\s*,\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*\)`)

func validateTemplateVarQuery(q string, cat KnownMetricCatalog) error {
	m := labelValuesRe.FindStringSubmatch(q)
	if len(m) != 3 {
		return nil
	}
	metricName, labelName := m[1], m[2]
	labels, ok := cat[metricName]
	if !ok {
		return fmt.Errorf("unknown metric %q", metricName)
	}
	if _, ok := labels[labelName]; !ok {
		return fmt.Errorf("metric %q does not have label %q", metricName, labelName)
	}
	return nil
}

// CheckExpr checks PromQL metric names, matcher labels (`{label=...}`), and grouping labels
// (`by (...)` / `without (...)`) against cat. It catches typos without claiming full PromQL parsing.
func CheckExpr(expr string, cat KnownMetricCatalog) error {
	refs := extractPromQLRefs(expr)
	if len(refs.metrics) == 0 {
		return fmt.Errorf("expression %q references no known metric identifier", expr)
	}

	var errs []error
	for _, metricName := range refs.metrics {
		if _, ok := cat[metricName]; !ok {
			errs = append(errs, fmt.Errorf("unknown metric %q in expr %q", metricName, expr))
		}
	}
	for _, sm := range refs.scopedLabels {
		labels, ok := cat[sm.metric]
		if !ok {
			continue // already reported unknown metric above
		}
		for _, lbl := range sm.labels {
			if _, ok := labels[lbl]; !ok {
				errs = append(errs, fmt.Errorf("unknown label %q on metric %q in expr %q", lbl, sm.metric, expr))
			}
		}
	}
	for _, lbl := range refs.groupLabels {
		matchedAny := false
		for _, metricName := range refs.metrics {
			if labels, ok := cat[metricName]; ok {
				if _, has := labels[lbl]; has {
					matchedAny = true
					break
				}
			}
		}
		if !matchedAny {
			errs = append(errs, fmt.Errorf("grouping label %q not found on any referenced metric %v", lbl, refs.metrics))
		}
	}
	return errors.Join(errs...)
}

type scopedMetricLabels struct {
	metric string
	labels []string
}

type promQLRefs struct {
	metrics      []string
	scopedLabels []scopedMetricLabels
	groupLabels  []string
}

var promKeywords = map[string]struct{}{
	"sum": {}, "avg": {}, "max": {}, "min": {}, "count": {}, "count_values": {},
	"topk": {}, "bottomk": {}, "quantile": {}, "stddev": {}, "stdvar": {}, "group": {},
	"rate": {}, "irate": {}, "increase": {}, "delta": {}, "idelta": {},
	"histogram_quantile": {}, "clamp": {}, "clamp_min": {}, "clamp_max": {},
	"abs": {}, "ceil": {}, "floor": {}, "round": {}, "time": {}, "vector": {}, "scalar": {},
	"absent": {}, "absent_over_time": {}, "changes": {}, "resets": {},
	"avg_over_time": {}, "max_over_time": {}, "min_over_time": {}, "sum_over_time": {},
	"label_replace": {}, "label_join": {},
	"by": {}, "without": {}, "on": {}, "ignoring": {}, "group_left": {}, "group_right": {},
	"bool": {}, "offset": {}, "and": {}, "or": {}, "unless": {}, "inf": {}, "nan": {},
}

func extractPromQLRefs(expr string) promQLRefs {
	var refs promQLRefs
	seenMetric := make(map[string]struct{})
	seenGroup := make(map[string]struct{})

	// Strip quoted strings while tracking bracketed label matchers separately.
	n := len(expr)
	for i := 0; i < n; {
		c := expr[i]
		if c == '"' || c == '\'' || c == '`' {
			i = skipQuoted(expr, i)
			continue
		}
		if c == '[' {
			end := strings.IndexByte(expr[i:], ']')
			if end >= 0 {
				i += end + 1
				continue
			}
		}
		if c >= '0' && c <= '9' {
			i = skipNumber(expr, i)
			continue
		}
		if !isIdentStart(c) {
			i++
			continue
		}

		start := i
		for i < n && isIdentCont(expr[i]) {
			i++
		}
		ident := expr[start:i]

		// Skip numeric unit suffixes (only possible if started with digit, guarded by isIdentStart).
		lower := strings.ToLower(ident)
		if lower == "by" || lower == "without" {
			j := skipSpaces(expr, i)
			if j < n && expr[j] == '(' {
				closeIdx := strings.IndexByte(expr[j:], ')')
				if closeIdx > 0 {
					list := expr[j+1 : j+closeIdx]
					for _, part := range strings.Split(list, ",") {
						lbl := strings.TrimSpace(part)
						if lbl != "" {
							if _, dup := seenGroup[lbl]; !dup {
								seenGroup[lbl] = struct{}{}
								refs.groupLabels = append(refs.groupLabels, lbl)
							}
						}
					}
					i = j + closeIdx + 1
					continue
				}
			}
		}

		if _, kw := promKeywords[lower]; kw {
			continue
		}

		// Ignore function calls foo(...) if an identifier not in keywords is immediately followed by '('.
		j := skipSpaces(expr, i)
		if j < n && expr[j] == '(' {
			continue
		}

		if _, dup := seenMetric[ident]; !dup {
			seenMetric[ident] = struct{}{}
			refs.metrics = append(refs.metrics, ident)
		}

		if j < n && expr[j] == '{' {
			closeBrace := findClosingBrace(expr, j)
			if closeBrace > j {
				lbls := extractMatcherLabels(expr[j+1 : closeBrace])
				if len(lbls) > 0 {
					refs.scopedLabels = append(refs.scopedLabels, scopedMetricLabels{
						metric: ident,
						labels: lbls,
					})
				}
				i = closeBrace + 1
			}
		}
	}
	return refs
}

func extractMatcherLabels(inside string) []string {
	var labels []string
	i := 0
	for i < len(inside) {
		i = skipSpaces(inside, i)
		if i < len(inside) && inside[i] == ',' {
			i++
			continue
		}
		start := i
		for i < len(inside) && isIdentCont(inside[i]) {
			i++
		}
		if i > start {
			labels = append(labels, inside[start:i])
		}
		// Advance to quoted matcher value and skip it so label values aren't mistaken for labels.
		for i < len(inside) && inside[i] != ',' {
			if inside[i] == '"' || inside[i] == '\'' || inside[i] == '`' {
				i = skipQuoted(inside, i)
			} else {
				i++
			}
		}
	}
	return labels
}

func skipNumber(s string, start int) int {
	i := start
	n := len(s)
	for i < n && ((s[i] >= '0' && s[i] <= '9') || s[i] == '.' || s[i] == '_') {
		i++
	}
	if i < n && (s[i] == 'e' || s[i] == 'E') {
		i++
		if i < n && (s[i] == '+' || s[i] == '-') {
			i++
		}
		for i < n && (s[i] >= '0' && s[i] <= '9') {
			i++
		}
	}
	// Consume any Prometheus duration unit suffix directly following a number (e.g. 5m, 30s, 1h).
	for i < n && ((s[i] >= 'a' && s[i] <= 'z') || (s[i] >= 'A' && s[i] <= 'Z')) {
		i++
	}
	return i
}

func skipQuoted(s string, start int) int {
	quote := s[start]
	for i := start + 1; i < len(s); i++ {
		if s[i] == '\\' && quote != '`' {
			i++
			continue
		}
		if s[i] == quote {
			return i + 1
		}
	}
	return len(s)
}

func findClosingBrace(s string, openIdx int) int {
	for i := openIdx + 1; i < len(s); i++ {
		if s[i] == '"' || s[i] == '\'' || s[i] == '`' {
			i = skipQuoted(s, i) - 1
			continue
		}
		if s[i] == '}' {
			return i
		}
	}
	return -1
}

func skipSpaces(s string, i int) int {
	for i < len(s) && unicode.IsSpace(rune(s[i])) {
		i++
	}
	return i
}

func isIdentStart(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || c == ':'
}

func isIdentCont(c byte) bool {
	return isIdentStart(c) || (c >= '0' && c <= '9')
}

// ParseAlertsYAML parses deployments/prometheus/alerts.yml using Go's standard library.
func ParseAlertsYAML(raw string) ([]AlertRule, error) {
	lines := strings.Split(strings.ReplaceAll(raw, "\r\n", "\n"), "\n")
	var rules []AlertRule
	var cur *AlertRule
	inExprBlock := false
	exprIndent := -1
	var exprLines []string

	flushExpr := func() {
		if cur != nil && len(exprLines) > 0 {
			cur.Expr = strings.TrimSpace(strings.Join(exprLines, " "))
			exprLines = nil
		}
		inExprBlock = false
		exprIndent = -1
	}

	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			if inExprBlock && cur != nil {
				// Ignore comment-only lines inside block scalars cleanly.
				continue
			}
			continue
		}

		indent := len(line) - len(strings.TrimLeft(line, " "))
		if inExprBlock {
			if indent > exprIndent {
				exprLines = append(exprLines, trimmed)
				continue
			}
			flushExpr()
		}

		if strings.HasPrefix(trimmed, "- alert:") {
			if cur != nil {
				rules = append(rules, *cur)
			}
			name := unquoteYAML(strings.TrimSpace(strings.TrimPrefix(trimmed, "- alert:")))
			cur = &AlertRule{Name: name}
			continue
		}
		if cur == nil {
			continue
		}
		switch {
		case strings.HasPrefix(trimmed, "expr:"):
			val := strings.TrimSpace(strings.TrimPrefix(trimmed, "expr:"))
			if val == ">" || val == "|" || val == ">-" || val == "|-" {
				inExprBlock = true
				exprIndent = indent
				exprLines = nil
			} else {
				cur.Expr = unquoteYAML(val)
			}
		case strings.HasPrefix(trimmed, "for:"):
			cur.For = unquoteYAML(strings.TrimSpace(strings.TrimPrefix(trimmed, "for:")))
		case strings.HasPrefix(trimmed, "runbook_url:"):
			cur.RunbookURL = unquoteYAML(strings.TrimSpace(strings.TrimPrefix(trimmed, "runbook_url:")))
		}
	}
	flushExpr()
	if cur != nil {
		rules = append(rules, *cur)
	}
	return rules, nil
}

func unquoteYAML(s string) string {
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		if u, err := strconv.Unquote(s); err == nil {
			return u
		}
	}
	if len(s) >= 2 && s[0] == '\'' && s[len(s)-1] == '\'' {
		return s[1 : len(s)-1]
	}
	return s
}

func validateAlertsFile(alertsPath, opsDocPath string, cat KnownMetricCatalog) error {
	raw, err := os.ReadFile(alertsPath)
	if err != nil {
		return fmt.Errorf("alerts: read %s: %w", alertsPath, err)
	}
	rules, err := ParseAlertsYAML(string(raw))
	if err != nil {
		return fmt.Errorf("alerts: parse %s: %w", alertsPath, err)
	}
	if len(rules) == 0 {
		return fmt.Errorf("alerts: no alert rules found in %s", alertsPath)
	}
	if len(rules) > MaxAlertRules {
		return fmt.Errorf("alerts: %d rules exceeds maximum %d", len(rules), MaxAlertRules)
	}

	var opsText string
	if opsDocPath != "" {
		b, err := os.ReadFile(opsDocPath)
		if err != nil {
			return fmt.Errorf("alerts: read operations doc %s: %w", opsDocPath, err)
		}
		opsText = string(b)
	}

	var errs []error
	for _, r := range rules {
		if r.Name == "" {
			errs = append(errs, fmt.Errorf("alerts: rule with empty alert name"))
			continue
		}
		if strings.TrimSpace(r.Expr) == "" {
			errs = append(errs, fmt.Errorf("alerts: rule %q missing expr", r.Name))
		} else if err := CheckExpr(r.Expr, cat); err != nil {
			errs = append(errs, fmt.Errorf("alerts: rule %q: %w", r.Name, err))
		}
		if strings.TrimSpace(r.For) == "" {
			errs = append(errs, fmt.Errorf("alerts: rule %q missing for duration", r.Name))
		}
		if strings.TrimSpace(r.RunbookURL) == "" {
			errs = append(errs, fmt.Errorf("alerts: rule %q missing annotations.runbook_url", r.Name))
		} else if opsText != "" {
			if idx := strings.IndexByte(r.RunbookURL, '#'); idx >= 0 {
				anchor := r.RunbookURL[idx:]
				slug := strings.TrimPrefix(anchor, "#")
				if !strings.Contains(opsText, `id="`+slug+`"`) && !strings.Contains(opsText, anchor) {
					errs = append(errs, fmt.Errorf("alerts: rule %q references missing anchor %q in %s", r.Name, anchor, opsDocPath))
				}
			}
		}
	}
	return errors.Join(errs...)
}
