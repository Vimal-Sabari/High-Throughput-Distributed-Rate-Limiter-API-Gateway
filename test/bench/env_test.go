// Package bench contains end-to-end synthetic and loopback gateway benchmark suites.
package bench

import (
	"flag"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"testing"
)

func TestMain(m *testing.M) {
	flag.Parse()
	if b := flag.Lookup("test.bench"); b != nil && b.Value.String() != "" {
		printBenchEnvHeader()
	}
	os.Exit(m.Run())
}

func printBenchEnvHeader() {
	fmt.Printf("env_go_version: %s\n", runtime.Version())
	fmt.Printf("env_goos: %s\n", runtime.GOOS)
	fmt.Printf("env_goarch: %s\n", runtime.GOARCH)
	fmt.Printf("env_num_cpu: %d\n", runtime.NumCPU())
	fmt.Printf("env_gomaxprocs: %d\n", runtime.GOMAXPROCS(0))
	if cpu := readCPUModel(); cpu != "" {
		fmt.Printf("env_cpu_model: %s\n", cpu)
	}
	if pwr := readPowerGovernor(); pwr != "" {
		fmt.Printf("env_power_plan: %s\n", pwr)
	}
}

func readCPUModel() string {
	switch runtime.GOOS {
	case "linux":
		b, err := os.ReadFile("/proc/cpuinfo")
		if err != nil {
			return ""
		}
		for _, line := range strings.Split(string(b), "\n") {
			if strings.HasPrefix(line, "model name") {
				if _, v, ok := strings.Cut(line, ":"); ok {
					return strings.TrimSpace(v)
				}
			}
		}
	case "windows":
		if out, err := exec.Command("powershell", "-NoProfile", "-Command", "(Get-CimInstance Win32_Processor | Select-Object -First 1 -ExpandProperty Name)").Output(); err == nil {
			if s := strings.TrimSpace(string(out)); s != "" {
				return s
			}
		}
		return strings.TrimSpace(os.Getenv("PROCESSOR_IDENTIFIER"))
	}
	return ""
}

func readPowerGovernor() string {
	switch runtime.GOOS {
	case "linux":
		b, err := os.ReadFile("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor")
		if err != nil {
			return "unreadable (container/VM)"
		}
		return strings.TrimSpace(string(b))
	case "windows":
		out, err := exec.Command("powercfg", "/getactivescheme").Output()
		if err != nil {
			return "unreadable"
		}
		return strings.TrimSpace(string(out))
	}
	return "unknown"
}
