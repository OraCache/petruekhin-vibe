package tracing

import (
	"github.com/grafana/pyroscope-go"
	"log/slog"
	"os"
)

// Profile starts one profiler per process, independently of OTLP tracing.
func Profile(service, instance string) func() {
	addr := os.Getenv("PYROSCOPE_SERVER_ADDRESS")
	if addr == "" {
		return func() {}
	}
	p, err := pyroscope.Start(pyroscope.Config{ApplicationName: service, ServerAddress: addr, Tags: map[string]string{"instance": instance}, DisableGCRuns: true, ProfileTypes: []pyroscope.ProfileType{pyroscope.ProfileCPU, pyroscope.ProfileAllocSpace, pyroscope.ProfileInuseSpace}})
	if err != nil {
		slog.Warn("start profiling", "error", err)
		return func() {}
	}
	return func() {
		if err := p.Stop(); err != nil {
			slog.Warn("stop profiling", "error", err)
		}
	}
}
