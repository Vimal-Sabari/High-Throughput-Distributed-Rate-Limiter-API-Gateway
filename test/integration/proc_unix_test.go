//go:build integration && !windows

package integration_test

import (
	"os"
	"os/exec"
	"strings"
	"syscall"
)

func isWindows() bool { return false }

func sendSIGHUP(p *os.Process) error {
	return p.Signal(syscall.SIGHUP)
}

func sendSIGTERM(p *os.Process) error {
	return p.Signal(syscall.SIGTERM)
}

func shouldBuildWithRace() (bool, string) {
	switch os.Getenv("GATEWAY_INTEGRATION_RACE") {
	case "1", "true":
		return true, "GATEWAY_INTEGRATION_RACE=1"
	case "0", "false":
		return false, "GATEWAY_INTEGRATION_RACE=0"
	}
	out, err := exec.Command("go", "env", "CGO_ENABLED").Output()
	if err == nil && strings.TrimSpace(string(out)) == "1" {
		return true, "CGO_ENABLED=1"
	}
	return false, "cgo unavailable"
}
