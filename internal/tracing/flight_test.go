package tracing

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"runtime/trace"
	"strings"
	"testing"
	"time"

	otel "go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
)

func TestFlightWindow(t *testing.T) {
	var window flightWindow
	start := time.Now()
	for _, tc := range []struct {
		name string
		at   time.Duration
		ms   time.Duration
		slot int
	}{
		{"first", 0, 100, 1},
		{"too soon", flightCooldown - time.Nanosecond, 500, 0},
		{"equal", flightCooldown, 100, 0},
		{"slower", flightCooldown, 150, 2},
		{"faster", 2 * flightCooldown, 140, 0},
		{"late", 2 * flightCooldown, 300, 3},
		{"full", 3 * flightCooldown, 1000, 0},
	} {
		capture, ok := window.next(start.Add(tc.at), tc.ms*time.Millisecond)
		if tc.slot == 0 {
			if ok {
				t.Errorf("%s: unexpected slot %d", tc.name, capture.slot)
			}
			continue
		}
		if !ok || capture.slot != tc.slot {
			t.Errorf("%s: slot %d (accepted=%t), want %d", tc.name, capture.slot, ok, tc.slot)
		}
		window = capture
	}
}

func TestFlightSnapshots(t *testing.T) {
	fr := trace.NewFlightRecorder(trace.FlightRecorderConfig{MinAge: 3 * time.Second})
	if err := fr.Start(); err != nil {
		t.Fatal(err)
	}
	defer fr.Stop()

	path := filepath.Join(t.TempDir(), "flight.trace")
	var active int32
	snapshots := make(chan flightSnapshot, 6)
	calls := 0
	metrics := func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		calls++
		return next(ctx, req)
	}
	intercept := flightInterceptor(func() int32 { return active }, snapshots, metrics)
	rpc := func(id byte, flags otel.TraceFlags, delay time.Duration) string {
		sc := otel.NewSpanContext(otel.SpanContextConfig{TraceID: otel.TraceID{id}, SpanID: otel.SpanID{1}, TraceFlags: flags})
		ctx := otel.ContextWithSpanContext(t.Context(), sc)
		_, err := intercept(ctx, nil, &grpc.UnaryServerInfo{FullMethod: "/test/slow"}, func(context.Context, any) (any, error) {
			time.Sleep(delay)
			return nil, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return sc.TraceID().String()
	}
	rpc(1, otel.FlagsSampled, 110*time.Millisecond) // disarmed
	active = 1
	rpc(2, 0, 110*time.Millisecond)
	rpc(3, otel.FlagsSampled, 0)
	id1 := rpc(4, otel.FlagsSampled, 110*time.Millisecond)
	rpc(5, otel.FlagsSampled, 120*time.Millisecond) // cooldown
	active = 2
	id2 := rpc(6, otel.FlagsSampled, 110*time.Millisecond)
	if calls != 6 {
		t.Fatalf("metrics saw %d calls, want 6", calls)
	}
	close(snapshots)
	for snapshot := range snapshots {
		snapshot.write(fr, path)
	}

	files, err := os.ReadDir(filepath.Dir(path))
	if err != nil || len(files) != 2 {
		t.Fatalf("files: %v, %v", files, err)
	}
	for _, tc := range []struct{ suffix, id string }{{".w1.1", id1}, {".w2.1", id2}} {
		file := path + tc.suffix
		out, err := exec.Command(filepath.Join(runtime.GOROOT(), "bin", "go"), "tool", "trace", "-d=parsed", file).CombinedOutput()
		if err != nil {
			t.Fatalf("parse %s: %v\n%s", file, err, out)
		}
		if !strings.Contains(string(out), `Category="slowRPC" Message="`+tc.id+`"`) {
			t.Errorf("%s: missing slowRPC traceID %s", file, tc.id)
		}
	}
}
