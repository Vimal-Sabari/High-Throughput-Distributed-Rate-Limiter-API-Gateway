package dashcheck

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// QueryStatus classifies the result of evaluating a dashboard or alert query against Prometheus.
type QueryStatus string

const (
	// StatusOKWithData indicates Prometheus evaluated the query cleanly and returned >= 1 series.
	StatusOKWithData QueryStatus = "OK with data"
	// StatusOKNoData indicates Prometheus evaluated valid PromQL with no matching series yet.
	StatusOKNoData QueryStatus = "OK no data"
	// StatusError indicates an HTTP failure, invalid PromQL, or Prometheus evaluation error.
	StatusError QueryStatus = "ERROR"
)

// LiveResult holds the evaluation result for a single dashboard panel or alert rule query.
type LiveResult struct {
	Source      string
	PanelOrRule string
	RefID       string
	Query       string
	Status      QueryStatus
	Series      int
	Detail      string
}

var templateVarSubstRe = strings.NewReplacer(
	"$__rate_interval", "1m",
	"${__rate_interval}", "1m",
)

// PrepareLiveExpr replaces Grafana template variables ($__rate_interval, $replica, $route, $pool,
// $upstream, and remaining $ident placeholders) so PromQL queries execute against /api/v1/query.
func PrepareLiveExpr(expr string) string {
	out := templateVarSubstRe.Replace(expr)
	var b strings.Builder
	for i := 0; i < len(out); i++ {
		if out[i] != '$' {
			b.WriteByte(out[i])
			continue
		}
		j := i + 1
		if j < len(out) && out[j] == '{' {
			closeIdx := strings.IndexByte(out[j:], '}')
			if closeIdx > 0 {
				b.WriteString(".*")
				i = j + closeIdx
				continue
			}
		}
		for j < len(out) && isIdentCont(out[j]) {
			j++
		}
		if j > i+1 {
			b.WriteString(".*")
			i = j - 1
			continue
		}
		b.WriteByte(out[i])
	}
	return b.String()
}

type promAPIResp struct {
	Status string `json:"status"`
	Error  string `json:"error"`
	Data   struct {
		ResultType string            `json:"resultType"`
		Result     []json.RawMessage `json:"result"`
	} `json:"data"`
}

// RunLive queries Prometheus /api/v1/query for every query in dashboardsDir (and alertsPath if non-empty),
// returning per-query statuses and whether any ERROR occurred.
func RunLive(ctx context.Context, promBaseURL, dashboardsDir, alertsPath string, client *http.Client) ([]LiveResult, bool, error) {
	if strings.TrimSpace(promBaseURL) == "" {
		return nil, true, fmt.Errorf("dashcheck: prometheus base URL is required")
	}
	promBaseURL = strings.TrimRight(promBaseURL, "/")
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}

	files, err := filepath.Glob(filepath.Join(dashboardsDir, "*.json"))
	if err != nil {
		return nil, true, fmt.Errorf("dashcheck: glob dashboards: %w", err)
	}
	sort.Strings(files)

	var results []LiveResult
	hasErr := false

	evalOne := func(source, title, refID, rawExpr string) {
		q := PrepareLiveExpr(rawExpr)
		res := evaluatePromQuery(ctx, client, promBaseURL, source, title, refID, q)
		if res.Status == StatusError {
			hasErr = true
		}
		results = append(results, res)
	}

	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			return nil, true, fmt.Errorf("%s: read: %w", f, err)
		}
		var d Dashboard
		if err := json.Unmarshal(raw, &d); err != nil {
			return nil, true, fmt.Errorf("%s: unmarshal: %w", f, err)
		}
		base := filepath.Base(f)
		for _, p := range d.Panels {
			for _, tgt := range p.Targets {
				evalOne(base, p.Title, tgt.RefID, tgt.Expr)
			}
		}
	}

	if alertsPath != "" {
		raw, err := os.ReadFile(alertsPath)
		if err != nil {
			return nil, true, fmt.Errorf("%s: read: %w", alertsPath, err)
		}
		rules, err := ParseAlertsYAML(string(raw))
		if err != nil {
			return nil, true, fmt.Errorf("%s: parse: %w", alertsPath, err)
		}
		base := filepath.Base(alertsPath)
		for _, r := range rules {
			evalOne(base, r.Name, "alert", r.Expr)
		}
	}

	return results, hasErr, nil
}

func evaluatePromQuery(ctx context.Context, client *http.Client, baseURL, source, title, refID, query string) LiveResult {
	u := baseURL + "/api/v1/query?query=" + url.QueryEscape(query)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return LiveResult{Source: source, PanelOrRule: title, RefID: refID, Query: query, Status: StatusError, Detail: err.Error()}
	}
	resp, err := client.Do(req)
	if err != nil {
		return LiveResult{Source: source, PanelOrRule: title, RefID: refID, Query: query, Status: StatusError, Detail: err.Error()}
	}
	defer func() { _ = resp.Body.Close() }()

	var parsed promAPIResp
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return LiveResult{
			Source: source, PanelOrRule: title, RefID: refID, Query: query,
			Status: StatusError, Detail: fmt.Sprintf("http %d decode error: %v", resp.StatusCode, err),
		}
	}
	if resp.StatusCode >= 400 || parsed.Status != "success" {
		detail := parsed.Error
		if detail == "" {
			detail = fmt.Sprintf("http %d status=%q", resp.StatusCode, parsed.Status)
		}
		return LiveResult{Source: source, PanelOrRule: title, RefID: refID, Query: query, Status: StatusError, Detail: detail}
	}

	if len(parsed.Data.Result) == 0 {
		return LiveResult{Source: source, PanelOrRule: title, RefID: refID, Query: query, Status: StatusOKNoData, Series: 0}
	}
	return LiveResult{
		Source: source, PanelOrRule: title, RefID: refID, Query: query,
		Status: StatusOKWithData, Series: len(parsed.Data.Result),
	}
}
