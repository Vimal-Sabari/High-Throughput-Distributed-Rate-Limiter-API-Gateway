//go:build integration && windows

package integration_test

import (
	"errors"
	"os"
)

func isWindows() bool { return true }

func sendSIGHUP(_ *os.Process) error {
	return errors.New("SIGHUP not supported on Windows")
}

func sendSIGTERM(p *os.Process) error {
	return p.Kill()
}

func shouldBuildWithRace() (bool, string) {
	return false, "windows"
}
