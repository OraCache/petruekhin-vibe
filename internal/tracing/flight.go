package tracing

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime/trace"
	"sync/atomic"
	"time"

	otel "go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
)

const (
	flightSlots    = 3
	flightCooldown = 10 * time.Second
)

// WithFlight captures up to three execution traces in each armed window.
// Wrap the per-request interceptor so unary calls and bidi items share one recorder.
func WithFlight(metrics grpc.UnaryServerInterceptor) grpc.UnaryServerInterceptor {
	path := os.Getenv("ORA_FLIGHT_PATH")
	if path == "" {
		return metrics
	}
	path, err := filepath.Abs(path)
	if err != nil {
		slog.Error("flight path", "error", err)
		return metrics
	}
	fr := trace.NewFlightRecorder(trace.FlightRecorderConfig{MinAge: 3 * time.Second, MaxBytes: 32 << 20})
	if err := fr.Start(); err != nil {
		slog.Error("flight start", "error", err)
		return metrics
	}

	var active atomic.Int32
	active.Store(flightArm())
	go func() {
		// shortcut: poll off the RPC path; use notifications if transitions need sub-100ms latency.
		for range time.Tick(100 * time.Millisecond) {
			active.Store(flightArm())
		}
	}()

	snapshots := make(chan flightSnapshot, 2*flightSlots)
	go func() {
		for snapshot := range snapshots {
			snapshot.write(fr, path)
		}
	}()
	return flightInterceptor(active.Load, snapshots, metrics)
}

func flightArm() int32 {
	if _, err := os.Stat("/run/ora-arm2"); err == nil {
		return 2
	}
	if _, err := os.Stat("/run/ora-arm1"); err == nil {
		return 1
	}
	return 0
}

type flightWindow struct {
	slot    int
	latency time.Duration
	at      time.Time
}

func (w flightWindow) next(now time.Time, elapsed time.Duration) (flightWindow, bool) {
	if w.slot == flightSlots || elapsed <= w.latency || (w.slot != 0 && now.Sub(w.at) < flightCooldown) {
		return w, false
	}
	return flightWindow{slot: w.slot + 1, latency: elapsed, at: now}, true
}

func flightInterceptor(active func() int32, snapshots chan<- flightSnapshot, metrics grpc.UnaryServerInterceptor) grpc.UnaryServerInterceptor {
	var windows [2]atomic.Pointer[flightWindow]
	for i := range windows {
		windows[i].Store(&flightWindow{})
	}
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		start := time.Now()
		res, err := metrics(ctx, req, info, next)
		now := time.Now()
		elapsed := now.Sub(start)
		if elapsed < 100*time.Millisecond {
			return res, err
		}
		sc := otel.SpanContextFromContext(ctx)
		window := active()
		if !sc.IsSampled() || window == 0 {
			return res, err
		}
		state := &windows[window-1]
		for {
			prev := state.Load()
			capture, ok := prev.next(now, elapsed)
			if !ok {
				break
			}
			if state.CompareAndSwap(prev, &capture) {
				id := sc.TraceID().String()
				trace.Log(ctx, "slowRPC", id)
				// The queue fits every slot even if the writer is blocked.
				snapshots <- flightSnapshot{window: window, slot: capture.slot, rpc: info.FullMethod, elapsed: elapsed, traceID: id}
				break
			}
		}
		return res, err
	}
}

type flightSnapshot struct {
	window  int32
	slot    int
	rpc     string
	elapsed time.Duration
	traceID string
}

func (s flightSnapshot) write(fr *trace.FlightRecorder, path string) {
	file := fmt.Sprintf("%s.w%d.%d", path, s.window, s.slot)
	f, err := os.OpenFile(file, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		slog.Error("flight open", "file", file, "error", err)
		return
	}
	slog.Info("flight trigger", "rpc", s.rpc, "elapsed", s.elapsed.String(), "traceID", s.traceID, "file", file)
	n, err := fr.WriteTo(f)
	if err := errors.Join(err, f.Close()); err != nil {
		slog.Error("flight write", "file", file, "error", err, "cleanup", os.Remove(file))
		return
	}
	slog.Info("flight saved", "file", file, "bytes", n)
}
