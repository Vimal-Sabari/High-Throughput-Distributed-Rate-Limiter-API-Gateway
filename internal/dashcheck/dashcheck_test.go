package dashcheck_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/dashcheck"
)

func repoPath(parts ...string) string {
	all := append([]string{"..", ".."}, parts...)
	return filepath.Join(all...)
}

func TestRepoDashboardsAndAlertsStaticValid(t *testing.T) {
	cat, err := dashcheck.DefaultCatalog()
	if err != nil {
		t.Fatalf("DefaultCatalog: %v", err)
	}
	err = dashcheck.ValidateStatic(
		repoPath("deployments", "grafana", "dashboards"),
		repoPath("deployments", "prometheus", "alerts.yml"),
		repoPath("docs", "OPERATIONS.md"),
		cat,
	)
	if err != nil {
		t.Fatalf("ValidateStatic failed:\n%v", err)
	}
}

func TestDashcheckCatchesMetricAndLabelTypos(t *testing.T) {
	cat, err := dashcheck.DefaultCatalog()
	if err != nil {
		t.Fatalf("DefaultCatalog: %v", err)
	}

	writeTestDash := func(dir, filename, uid, title, expr string) {
		t.Helper()
		payload := map[string]any{
			"id":    nil,
			"uid":   uid,
			"title": title,
			"panels": []any{
				map[string]any{
					"id":          1,
					"title":       "Test Panel",
					"description": "Test description",
					"datasource":  map[string]any{"type": "prometheus", "uid": "prometheus"},
					"fieldConfig": map[string]any{"defaults": map[string]any{"unit": "reqps"}},
					"targets":     []any{map[string]any{"refId": "A", "expr": expr}},
				},
			},
		}
		b, _ := json.Marshal(payload)
		if err := os.WriteFile(filepath.Join(dir, filename), b, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("rejects misspelled metric", func(t *testing.T) {
		dir := t.TempDir()
		writeTestDash(dir, "bad.json", "u1", "Bad Metric", `sum(rate(gateway_http_request_total[1m]))`)
		err := dashcheck.ValidateStatic(dir, "", "", cat)
		if err == nil || !strings.Contains(err.Error(), "gateway_http_request_total") {
			t.Fatalf("expected unknown metric error, got %v", err)
		}
	})

	t.Run("rejects misspelled label in matcher", func(t *testing.T) {
		dir := t.TempDir()
		writeTestDash(dir, "badlabel.json", "u2", "Bad Label", `sum(rate(gateway_http_requests_total{status="5xx"}[1m]))`)
		err := dashcheck.ValidateStatic(dir, "", "", cat)
		if err == nil || !strings.Contains(err.Error(), `"status"`) {
			t.Fatalf("expected unknown label error, got %v", err)
		}
	})

	t.Run("rejects misspelled label in grouping by clause", func(t *testing.T) {
		dir := t.TempDir()
		writeTestDash(dir, "badgroup.json", "u3", "Bad Group", `sum by (status_code) (rate(gateway_http_requests_total[1m]))`)
		err := dashcheck.ValidateStatic(dir, "", "", cat)
		if err == nil || !strings.Contains(err.Error(), `"status_code"`) {
			t.Fatalf("expected unknown grouping label error, got %v", err)
		}
	})

	t.Run("rejects duplicate UID across dashboards", func(t *testing.T) {
		dir := t.TempDir()
		writeTestDash(dir, "a.json", "dup-uid", "One", `sum(gateway_http_in_flight_requests)`)
		writeTestDash(dir, "b.json", "dup-uid", "Two", `sum(gateway_http_in_flight_requests)`)
		err := dashcheck.ValidateStatic(dir, "", "", cat)
		if err == nil || !strings.Contains(err.Error(), "duplicate dashboard uid") {
			t.Fatalf("expected duplicate uid error, got %v", err)
		}
	})

	t.Run("rejects derived total minus upstream overhead query", func(t *testing.T) {
		dir := t.TempDir()
		writeTestDash(dir, "overhead.json", "u4", "Gateway Overhead", `gateway_http_request_duration_seconds_sum - gateway_upstream_header_duration_seconds_sum`)
		err := dashcheck.ValidateStatic(dir, "", "", cat)
		if err == nil {
			t.Fatal("expected derived overhead subtraction check error, got nil")
		}
	})
}

func TestPrepareAndRunLiveMockPrometheus(t *testing.T) {
	gotExpr := dashcheck.PrepareLiveExpr(`sum(rate(gateway_http_requests_total{instance=~"$replica",route=~"$route"}[$__rate_interval]))`)
	wantExpr := `sum(rate(gateway_http_requests_total{instance=~".*",route=~".*"}[1m]))`
	if gotExpr != wantExpr {
		t.Fatalf("PrepareLiveExpr = %q, want %q", gotExpr, wantExpr)
	}

	dir := t.TempDir()
	dash := `{
		"id": null,
		"uid": "live-test",
		"title": "Live Test",
		"panels": [
			{
				"id": 1,
				"title": "With Data",
				"description": "desc",
				"datasource": {"type": "prometheus", "uid": "prometheus"},
				"fieldConfig": {"defaults": {"unit": "reqps"}},
				"targets": [{"refId": "A", "expr": "rate(gateway_http_requests_total{route=~\"$route\"}[$__rate_interval])"}]
			},
			{
				"id": 2,
				"title": "No Data",
				"description": "desc",
				"datasource": {"type": "prometheus", "uid": "prometheus"},
				"fieldConfig": {"defaults": {"unit": "ops"}},
				"targets": [{"refId": "A", "expr": "rate(gateway_panics_total[$__rate_interval])"}]
			},
			{
				"id": 3,
				"title": "Bad Query",
				"description": "desc",
				"datasource": {"type": "prometheus", "uid": "prometheus"},
				"fieldConfig": {"defaults": {"unit": "short"}},
				"targets": [{"refId": "A", "expr": "broken_query"}]
			}
		]
	}`
	if err := os.WriteFile(filepath.Join(dir, "live.json"), []byte(dash), 0o600); err != nil {
		t.Fatal(err)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("query")
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(q, "gateway_http_requests_total"):
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[1700000000,"1"]}]}}`))
		case strings.Contains(q, "gateway_panics_total"):
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`))
		default:
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"status":"error","errorType":"bad_data","error":"parse error"}`))
		}
	}))
	defer srv.Close()

	results, hasErr, err := dashcheck.RunLive(context.Background(), srv.URL, dir, "", srv.Client())
	if err != nil {
		t.Fatalf("RunLive unexpected fatal error: %v", err)
	}
	if !hasErr || len(results) != 3 {
		t.Fatalf("hasErr=%v results=%v, want hasErr=true len=3", hasErr, results)
	}
	if results[0].Status != dashcheck.StatusOKWithData {
		t.Errorf("result[0] = %s, want OK with data", results[0].Status)
	}
	if results[1].Status != dashcheck.StatusOKNoData {
		t.Errorf("result[1] = %s, want OK no data", results[1].Status)
	}
	if results[2].Status != dashcheck.StatusError {
		t.Errorf("result[2] = %s, want ERROR", results[2].Status)
	}
}
