package tracing

import (
	"context"
	otel "go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"log/slog"
	"os"
	"runtime/trace"
	"sync"
	"time"
)

// FlightOption arms a single capture per server for the local diagnostic run.
func FlightOption() grpc.ServerOption {
	path := os.Getenv("ORA_FLIGHT_PATH")
	if path == "" {
		return grpc.EmptyServerOption{}
	}
	fr := trace.NewFlightRecorder(trace.FlightRecorderConfig{MinAge: 3 * time.Second, MaxBytes: 32 << 20})
	if err := fr.Start(); err != nil {
		slog.Error("flight start", "error", err)
		return grpc.EmptyServerOption{}
	}
	var once sync.Once
	return grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		start := time.Now()
		res, err := next(ctx, req)
		elapsed := time.Since(start)
		sc := otel.SpanContextFromContext(ctx)
		if elapsed >= 100*time.Millisecond && sc.IsSampled() {
			once.Do(func() {
				trace.Log(ctx, "slowRPC", sc.TraceID().String())
				slog.Info("flight trigger", "rpc", info.FullMethod, "elapsed", elapsed.String(), "traceID", sc.TraceID().String())
				go func() {
					defer fr.Stop()
					f, e := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
					if e != nil {
						slog.Error("flight open", "error", e)
						return
					}
					n, e := fr.WriteTo(f)
					ce := f.Close()
					if e != nil || ce != nil {
						slog.Error("flight write", "error", e, "close", ce)
						return
					}
					slog.Info("flight saved", "bytes", n)
				}()
			})
		}
		return res, err
	})
}
