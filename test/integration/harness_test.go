//go:build integration

package integration_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/quotacheck"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/redisstore"
)

var (
	binDir         string
	gatewayBin     string
	mockBackendBin string
	buildModeDesc  string
	prefixSeq      atomic.Uint64
)

func TestMain(m *testing.M) {
	if isWindows() {
		fmt.Println("test/integration: skipping multi-process binary build on Windows")
		os.Exit(m.Run())
	}

	tmpDir, err := os.MkdirTemp("", "gw-integ-bins-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "create temp bin dir: %v\n", err)
		os.Exit(1)
	}
	binDir = tmpDir
	gatewayBin = filepath.Join(tmpDir, "gateway")
	mockBackendBin = filepath.Join(tmpDir, "mockbackend")

	useRace, reason := shouldBuildWithRace()
	buildArgs := []string{"build"}
	if useRace {
		buildArgs = append(buildArgs, "-race")
		buildModeDesc = fmt.Sprintf("-race (%s)", reason)
	} else {
		buildModeDesc = fmt.Sprintf("non-race (%s)", reason)
	}
	fmt.Printf("test/integration: building binaries with %s\n", buildModeDesc)

	repoRoot := findRepoRoot()
	build := func(outPath, pkg string) {
		args := append(append([]string(nil), buildArgs...), "-o", outPath, pkg)
		cmd := exec.Command("go", args...)
		cmd.Dir = repoRoot
		if out, err := cmd.CombinedOutput(); err != nil {
			fmt.Fprintf(os.Stderr, "go build %s failed: %v\n%s\n", pkg, err, out)
			_ = os.RemoveAll(tmpDir)
			os.Exit(1)
		}
	}

	build(gatewayBin, "./cmd/gateway")
	build(mockBackendBin, "./cmd/mockbackend")

	code := m.Run()
	_ = os.RemoveAll(tmpDir)
	os.Exit(code)
}

func findRepoRoot() string {
	wd, err := os.Getwd()
	if err != nil {
		return "../.."
	}
	for dir := wd; ; {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "../.."
		}
		dir = parent
	}
}

type replicaProc struct {
	id         string
	baseURL    string
	addr       string
	routesPath string
	logPath    string
	cmd        *exec.Cmd
	killed     bool
}

type clusterHarness struct {
	t           *testing.T
	redisAddr   string
	redisPrefix string
	redisClient *redisstore.Client
	backendURL  string
	backendProc *exec.Cmd
	replicas    []*replicaProc
}

func skipOrRequireEnv(t *testing.T) (string, string) {
	t.Helper()
	if isWindows() {
		t.Skip("multi-process integration tests require Unix signals (SIGHUP/SIGTERM); skipping on Windows")
	}
	addr := strings.TrimSpace(os.Getenv("GATEWAY_TEST_REDIS_ADDR"))
	if addr == "" {
		t.Skip("GATEWAY_TEST_REDIS_ADDR not set; run: make redis-up && GATEWAY_TEST_REDIS_ADDR=127.0.0.1:6379 go test -tags integration -v ./test/integration/...")
	}
	pass := os.Getenv("GATEWAY_TEST_REDIS_PASSWORD")

	client, err := redisstore.New(config.RedisConfig{
		Addr:         addr,
		Password:     pass,
		KeyPrefix:    "itcheck",
		PoolSize:     4,
		DialTimeout:  time.Second,
		ReadTimeout:  time.Second,
		WriteTimeout: time.Second,
		PoolTimeout:  time.Second,
		OpTimeout:    time.Second,
	})
	if err != nil {
		t.Fatalf("redisstore.New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := client.Ping(ctx); err != nil {
		_ = client.Close()
		t.Skipf("Redis unreachable at %q (%v); start with: make redis-up", addr, err)
	}
	_ = client.Close()
	return addr, pass
}

func startCluster(t *testing.T, numReplicas int, backendMode string, makeRoutes func(backendURL string) config.RoutesConfig) *clusterHarness {
	t.Helper()
	return startClusterWithEnv(t, numReplicas, backendMode, "", nil, makeRoutes)
}

func startClusterWithEnv(
	t *testing.T,
	numReplicas int,
	backendMode string,
	overrideRedisAddr string,
	extraEnv []string,
	makeRoutes func(backendURL string) config.RoutesConfig,
) *clusterHarness {
	t.Helper()
	realRedisAddr, redisPass := skipOrRequireEnv(t)
	gwRedisAddr := realRedisAddr
	if overrideRedisAddr != "" {
		gwRedisAddr = overrideRedisAddr
	}

	prefix := fmt.Sprintf("it%x_%d", uint32(time.Now().UnixNano()), prefixSeq.Add(1))
	redisClient, err := redisstore.New(config.RedisConfig{
		Addr:         realRedisAddr,
		Password:     redisPass,
		KeyPrefix:    prefix,
		PoolSize:     8,
		DialTimeout:  time.Second,
		ReadTimeout:  time.Second,
		WriteTimeout: time.Second,
		PoolTimeout:  time.Second,
		OpTimeout:    time.Second,
	})
	if err != nil {
		t.Fatalf("redisstore.New cluster client: %v", err)
	}

	tmpDir := t.TempDir()
	h := &clusterHarness{
		t:           t,
		redisAddr:   realRedisAddr,
		redisPrefix: prefix,
		redisClient: redisClient,
	}

	// Start shared mockbackend.
	mbAddr, mbCmd, mbLog := startProcessWithRetry(t, "mockbackend", filepath.Join(tmpDir, "mockbackend.log"), func(addr string) *exec.Cmd {
		return exec.Command(mockBackendBin, "-addr", addr)
	}, func(baseURL string) bool {
		return checkHTTPHealth(baseURL + "/healthz")
	})
	_ = mbLog
	h.backendURL = "http://" + mbAddr
	h.backendProc = mbCmd

	routesCfg := makeRoutes(h.backendURL)

	for i := 0; i < numReplicas; i++ {
		idx := i + 1
		instanceID := fmt.Sprintf("gw-it-%d", idx)
		routesPath := filepath.Join(tmpDir, fmt.Sprintf("routes-%d.json", idx))
		writeRoutesFile(t, routesPath, routesCfg)
		logPath := filepath.Join(tmpDir, fmt.Sprintf("replica-%d.log", idx))

		addr, cmd, _ := startProcessWithRetry(t, instanceID, logPath, func(listenAddr string) *exec.Cmd {
			c := exec.Command(gatewayBin)
			env := []string{
				"GATEWAY_LISTEN_ADDR=" + listenAddr,
				"GATEWAY_ADMIN_ADDR=",
				"GATEWAY_ROUTES_FILE=" + routesPath,
				"GATEWAY_LIMITER_BACKEND=" + backendMode,
				"GATEWAY_REDIS_ADDR=" + gwRedisAddr,
				"GATEWAY_REDIS_PASSWORD=" + redisPass,
				"GATEWAY_REDIS_KEY_PREFIX=" + prefix,
				"GATEWAY_REDIS_REQUIRE_ON_START=" + boolString(backendMode == config.LimiterBackendRedis),
				"GATEWAY_INSTANCE_ID=" + instanceID,
				"GATEWAY_LOG_LEVEL=warn",
				"GATEWAY_LOG_FORMAT=json",
			}
			env = append(env, extraEnv...)
			c.Env = append(os.Environ(), env...)
			return c
		}, func(baseURL string) bool {
			return checkHTTPHealth(baseURL + "/healthz")
		})

		h.replicas = append(h.replicas, &replicaProc{
			id:         instanceID,
			baseURL:    "http://" + addr,
			addr:       addr,
			routesPath: routesPath,
			logPath:    logPath,
			cmd:        cmd,
		})
	}

	t.Cleanup(func() {
		if t.Failed() {
			for _, rp := range h.replicas {
				if data, err := os.ReadFile(rp.logPath); err == nil {
					t.Logf("=== %s log (%s) ===\n%s", rp.id, buildModeDesc, string(data))
				}
			}
			if data, err := os.ReadFile(filepath.Join(tmpDir, "mockbackend.log")); err == nil {
				t.Logf("=== mockbackend log ===\n%s", string(data))
			}
		}

		for _, rp := range h.replicas {
			if !rp.killed && rp.cmd != nil && rp.cmd.Process != nil {
				terminateProcess(rp.cmd)
			}
		}
		if h.backendProc != nil && h.backendProc.Process != nil {
			terminateProcess(h.backendProc)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		cleanupRedisPrefix(ctx, h.redisClient, h.redisPrefix)
		_ = h.redisClient.Close()
	})

	return h
}

func boolString(b bool) string {
	if b {
		return "true"
	}
	return "false"
}

func freeLoopbackAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func startProcessWithRetry(
	t *testing.T,
	name string,
	logPath string,
	makeCmd func(addr string) *exec.Cmd,
	ready func(baseURL string) bool,
) (string, *exec.Cmd, string) {
	t.Helper()
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		addr := freeLoopbackAddr(t)
		logFile, err := os.Create(logPath)
		if err != nil {
			t.Fatalf("create log file %s: %v", logPath, err)
		}

		cmd := makeCmd(addr)
		cmd.Stdout = logFile
		cmd.Stderr = logFile
		if err := cmd.Start(); err != nil {
			_ = logFile.Close()
			lastErr = err
			continue
		}

		waitDone := make(chan error, 1)
		go func() {
			waitDone <- cmd.Wait()
		}()

		baseURL := "http://" + addr
		deadline := time.Now().Add(10 * time.Second)
		started := false
		for time.Now().Before(deadline) {
			select {
			case exitErr := <-waitDone:
				_ = logFile.Close()
				lastErr = fmt.Errorf("%s exited early: %v", name, exitErr)
				goto nextAttempt
			default:
			}
			if ready(baseURL) {
				started = true
				break
			}
			time.Sleep(40 * time.Millisecond)
		}

		if started {
			// Keep file handle closed on parent? Process already inherited fd.
			_ = logFile.Close()
			return addr, cmd, logPath
		}
		_ = cmd.Process.Kill()
		<-waitDone
		_ = logFile.Close()
		lastErr = fmt.Errorf("%s did not pass /healthz within 10s", name)
	nextAttempt:
	}
	t.Fatalf("failed to start %s after 3 attempts: %v", name, lastErr)
	return "", nil, ""
}

func checkHTTPHealth(url string) bool {
	c := &http.Client{Timeout: 300 * time.Millisecond}
	resp, err := c.Get(url)
	if err != nil {
		return false
	}
	_ = resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

func terminateProcess(cmd *exec.Cmd) {
	if cmd == nil || cmd.Process == nil {
		return
	}
	_ = sendSIGTERM(cmd.Process)
	done := make(chan struct{})
	go func() {
		_, _ = cmd.Process.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		_ = cmd.Process.Kill()
		<-done
	}
}

func writeRoutesFile(t *testing.T, path string, cfg config.RoutesConfig) {
	t.Helper()
	b, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		t.Fatalf("marshal routes: %v", err)
	}
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatalf("write routes %s: %v", path, err)
	}
}

func cleanupRedisPrefix(ctx context.Context, client *redisstore.Client, prefix string) {
	if client == nil {
		return
	}
	cmd := client.Cmdable()
	pattern := prefix + ":*"
	var cursor uint64
	for {
		keys, next, err := cmd.Scan(ctx, cursor, pattern, 100).Result()
		if err != nil {
			return
		}
		if len(keys) > 0 {
			_ = cmd.Del(ctx, keys...).Err()
		}
		cursor = next
		if cursor == 0 {
			return
		}
	}
}

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func (h *clusterHarness) targets() []string {
	out := make([]string, len(h.replicas))
	for i, rp := range h.replicas {
		out[i] = rp.baseURL
	}
	return out
}

func logJSONReport(t *testing.T, label string, rep quotacheck.Report) {
	t.Helper()
	b, err := json.Marshal(rep)
	if err != nil {
		t.Fatalf("marshal report: %v", err)
	}
	t.Logf("%s [%s]: %s", label, buildModeDesc, string(b))
}
