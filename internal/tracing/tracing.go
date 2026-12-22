package tracing

import (
	"context"
	"log/slog"
	"os"
	"strings"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/stats"
)

// Start enables batched OTLP/gRPC export only when an endpoint is configured.
func Start(service, instance string) (trace.TracerProvider, func(*slog.Logger), error) {
	if strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")) == "" &&
		strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")) == "" {
		return nil, func(*slog.Logger) {}, nil
	}
	ctx := context.Background()
	res, err := resource.New(ctx, resource.WithAttributes(
		attribute.String("service.name", service),
		attribute.String("service.instance.id", instance),
	), resource.WithFromEnv())
	if err != nil {
		return nil, nil, err
	}
	exporter, err := otlptracegrpc.New(ctx)
	if err != nil {
		return nil, nil, err
	}
	tp := sdktrace.NewTracerProvider(sdktrace.WithResource(res), sdktrace.WithBatcher(exporter))
	return tp, func(logger *slog.Logger) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := tp.Shutdown(ctx); err != nil {
			logger.Warn("shut down tracing", "error", err)
		}
	}, nil
}

func ServerOption(tp trace.TracerProvider) grpc.ServerOption {
	if tp == nil {
		return grpc.EmptyServerOption{}
	}
	return grpc.StatsHandler(otelgrpc.NewServerHandler(otelgrpc.WithTracerProvider(tp),
		otelgrpc.WithPropagators(propagation.TraceContext{}), otelgrpc.WithMeterProvider(noop.NewMeterProvider())))
}

func ClientOption(tp trace.TracerProvider) grpc.DialOption {
	if tp == nil {
		return grpc.EmptyDialOption{}
	}
	handler := otelgrpc.NewClientHandler(otelgrpc.WithTracerProvider(tp),
		otelgrpc.WithPropagators(propagation.TraceContext{}), otelgrpc.WithMeterProvider(noop.NewMeterProvider()))
	return grpc.WithStatsHandler(storageStats{handler})
}

type storageStats struct{ stats.Handler }
type storageAttempt struct{}

func (h storageStats) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	ctx = h.Handler.TagRPC(ctx, info)
	// Only the unary cache service, not the shared bidi pipe or membership RPCs.
	span := trace.SpanFromContext(ctx)
	if !span.SpanContext().IsSampled() || !strings.HasPrefix(info.FullMethodName, "/gateway.v1.CacheGateway/") {
		return ctx
	}
	if info.NameResolutionDelay {
		// Initial resolution precedes TagRPC; grpc-go only exposes a flag.
		span.SetAttributes(attribute.Bool("grpc.name_resolution_delayed", true))
	}
	return context.WithValue(ctx, storageAttempt{}, span)
}

func (h storageStats) HandleRPC(ctx context.Context, event stats.RPCStats) {
	if span, ok := ctx.Value(storageAttempt{}).(trace.Span); ok {
		switch e := event.(type) {
		case *stats.Begin:
			span.AddEvent("grpc.begin", trace.WithAttributes(attribute.Bool("grpc.transparent_retry", e.IsTransparentRetryAttempt)))
		case *stats.DelayedPickComplete:
			span.AddEvent("grpc.delayed_pick_complete")
		case *stats.OutHeader:
			// Includes transport pick and stream quota wait; not a socket write.
			span.AddEvent("grpc.out_header")
		case *stats.OutPayload:
			// After marshal and transport enqueue, not flush.
			span.AddEvent("grpc.out_payload", trace.WithTimestamp(e.SentTime))
		case *stats.InHeader:
			span.AddEvent("grpc.in_header")
		case *stats.InPayload:
			span.AddEvent("grpc.in_payload", trace.WithTimestamp(e.RecvTime))
		case *stats.InTrailer:
			// Transport reader can observe trailers before the caller decodes the payload.
			span.AddEvent("grpc.in_trailer")
		case *stats.End:
			span.AddEvent("grpc.end", trace.WithTimestamp(e.EndTime))
		}
	}
	h.Handler.HandleRPC(ctx, event) // otelgrpc closes this attempt on End.
}
