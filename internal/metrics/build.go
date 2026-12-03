package metrics

import (
	"runtime"
	"runtime/debug"

	"github.com/prometheus/client_golang/prometheus"
)

type buildCollector struct {
	desc      *prometheus.Desc
	version   string
	goVersion string
}

func newBuildCollector(version string) *buildCollector {
	goVer := runtime.Version()
	if version == "" {
		version = ResolveVersion()
	}
	return &buildCollector{
		version:   version,
		goVersion: goVer,
		desc: prometheus.NewDesc(
			"gateway_build_info",
			"Constant 1 build metadata metric identifying gateway binary version and Go toolchain version.",
			[]string{"version", "go_version"}, nil,
		),
	}
}

// ResolveVersion returns the module version or VCS revision embedded at build time, falling back to "dev".
func ResolveVersion() string {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return "dev"
	}
	if bi.Main.Version != "" && bi.Main.Version != "(devel)" {
		return bi.Main.Version
	}
	for _, s := range bi.Settings {
		if s.Key == "vcs.revision" && s.Value != "" {
			if len(s.Value) > 12 {
				return s.Value[:12]
			}
			return s.Value
		}
	}
	return "dev"
}

func (c *buildCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.desc
}

func (c *buildCollector) Collect(ch chan<- prometheus.Metric) {
	ch <- prometheus.MustNewConstMetric(c.desc, prometheus.GaugeValue, 1, c.version, c.goVersion)
}
