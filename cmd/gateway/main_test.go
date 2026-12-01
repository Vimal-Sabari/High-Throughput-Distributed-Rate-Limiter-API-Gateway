package main

import (
	"bufio"
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestGatewaySmokeSIGTERM(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("SIGTERM graceful shutdown smoke test requires POSIX signals; skipping on Windows")
	}

	routesPath := filepath.Join(t.TempDir(), "routes.json")
	routesJSON := `{"pools":[{"name":"p1","instances":[{"url":"http://127.0.0.1:9001"}]}],"routes":[{"id":"r1","path_prefix":"/","pool":"p1"}]}`
	if err := os.WriteFile(routesPath, []byte(routesJSON), 0o600); err != nil {
		t.Fatalf("WriteFile error: %v", err)
	}

	binPath := filepath.Join(t.TempDir(), "gateway")
	buildCmd := exec.Command("go", "build", "-o", binPath, ".")
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("failed to build gateway binary: %v\n%s", err, out)
	}

	cmd := exec.Command(binPath)
	cmd.Env = append(os.Environ(),
		"GATEWAY_LISTEN_ADDR=127.0.0.1:0",
		"GATEWAY_ROUTES_FILE="+routesPath,
	)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("StdoutPipe() error: %v", err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	if err := cmd.Start(); err != nil {
		t.Fatalf("failed to start gateway binary: %v", err)
	}

	var output strings.Builder
	started := make(chan struct{})
	scanDone := make(chan error, 1)
	go func() {
		scanner := bufio.NewScanner(stdout)
		signaledStart := false
		for scanner.Scan() {
			line := scanner.Text()
			output.WriteString(line)
			output.WriteByte('\n')
			if !signaledStart && strings.Contains(line, "starting") {
				signaledStart = true
				close(started)
			}
		}
		if !signaledStart {
			close(started)
		}
		scanDone <- scanner.Err()
	}()

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatal("timed out waiting for gateway to log startup")
	}

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		_ = cmd.Process.Kill()
		t.Fatalf("failed to send SIGTERM: %v", err)
	}

	waitCh := make(chan error, 1)
	go func() {
		waitCh <- cmd.Wait()
	}()

	select {
	case waitErr := <-waitCh:
		if waitErr != nil {
			t.Fatalf("gateway exited with non-zero status: %v\nstdout:\n%s\nstderr:\n%s", waitErr, output.String(), stderr.String())
		}
	case <-time.After(5 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatal("timed out waiting for gateway to exit after SIGTERM")
	}

	if scanErr := <-scanDone; scanErr != nil {
		t.Fatalf("scanner error: %v", scanErr)
	}

	if !strings.Contains(output.String(), "shutting down") {
		t.Fatalf("expected \"shutting down\" in logs, got:\n%s", output.String())
	}
}

func TestGatewayInvalidRoutesFileExitsNonZero(t *testing.T) {
	routesPath := filepath.Join(t.TempDir(), "bad-routes.json")
	badJSON := `{"pools":[{"name":"p1","instances":[]}],"routes":[{"id":"r1","path_prefix":"bad","pool":"missing"}]}`
	if err := os.WriteFile(routesPath, []byte(badJSON), 0o600); err != nil {
		t.Fatalf("WriteFile error: %v", err)
	}

	cmd := exec.Command("go", "run", ".")
	cmd.Env = append(os.Environ(),
		"GATEWAY_LISTEN_ADDR=127.0.0.1:0",
		"GATEWAY_ROUTES_FILE="+routesPath,
	)
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("expected non-zero exit for invalid routes file, output:\n%s", out)
	}
	outStr := string(out)
	for _, want := range []string{"p1", "r1", "missing"} {
		if !strings.Contains(outStr, want) {
			t.Errorf("output missing %q:\n%s", want, outStr)
		}
	}
}
