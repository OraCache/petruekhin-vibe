package node

import (
	"context"
	pb "github.com/OraCache/oracache/gen/gateway/v1"
	b "github.com/OraCache/oracache/internal/bidi"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"os"
	"strconv"
	"time"
)

var batch, _ = strconv.Atoi(os.Getenv("BENCH_BATCH"))

type benchServer struct {
	b.UnimplementedPipeServer
	c       *cacheServer
	metrics grpc.UnaryServerInterceptor
}

func registerBench(s *grpc.Server, c *cacheServer, m grpc.UnaryServerInterceptor) {
	if batch > 0 {
		b.RegisterPipeServer(s, &benchServer{c: c, metrics: m})
	}
}
func (p *benchServer) Run(s b.Pipe_RunServer) error {
	// Even an unsampled item must not inherit the shared stream's span.
	ctx, cancel := context.WithCancel(trace.ContextWithSpanContext(s.Context(), trace.SpanContext{}))
	defer cancel()
	q := make(chan *b.Resp, 4096)
	sem := make(chan struct{}, 4096)
	errs := make(chan error, 1)
	go func() {
		for {
			a, e := s.Recv()
			if e != nil {
				errs <- e
				return
			}
			if len(a.Items) > batch {
				errs <- status.Error(codes.InvalidArgument, "batch")
				return
			}
			received := time.Now()
			for _, x := range a.Items {
				select {
				case sem <- struct{}{}:
				case <-ctx.Done():
					return
				}
				go func() {
					defer func() { <-sem }()
					y := p.one(ctx, x, received)
					select {
					case q <- y:
					case <-ctx.Done():
					}
				}()
			}
		}
	}()
	for {
		select {
		case e := <-errs:
			return e
		case <-ctx.Done():
			return ctx.Err()
		case y := <-q:
			a := []*b.Resp{y}
			n := min(len(q), batch-1)
			for range n {
				a = append(a, <-q)
			}
			if e := s.Send(&b.Replies{Items: a}); e != nil {
				return e
			}
		}
	}
}
func (p *benchServer) one(ctx context.Context, x *b.Req, received time.Time) *b.Resp {
	y := &b.Resp{Id: x.Id}
	if len(x.Route) == 0 || (x.Get == nil) == (x.Put == nil) {
		y.Code = int32(codes.InvalidArgument)
		return y
	}
	if x.Deadline >= 0 || x.Deadline < -int64(10*time.Second) {
		y.Code = int32(codes.InvalidArgument)
		return y
	}
	ctx, cancel := context.WithDeadline(ctx, received.Add(time.Duration(-x.Deadline)))
	defer cancel()
	if ctx.Err() != nil {
		y.Code = int32(status.FromContextError(ctx.Err()).Code())
		return y
	}
	ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("oracache-route-bin", string(x.Route)))
	var r any = x.Get
	method := pb.CacheGateway_Get_FullMethodName
	if x.Put != nil {
		method = pb.CacheGateway_Put_FullMethodName
		r = x.Put
	}
	if x.Traceparent != "" {
		ctx = propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": x.Traceparent, "tracestate": x.Tracestate})
		if tp := p.c.n.cfg.TracerProvider; tp != nil && trace.SpanContextFromContext(ctx).IsSampled() {
			var span trace.Span
			ctx, span = tp.Tracer("oracache/bidi").Start(ctx, "bidi.handle", trace.WithSpanKind(trace.SpanKindServer), trace.WithAttributes(attribute.String("rpc.method", method)))
			defer span.End()
		}
	}
	info := &grpc.UnaryServerInfo{Server: p.c, FullMethod: method}
	h := func(ctx context.Context, _ any) (any, error) {
		if x.Get != nil {
			return p.c.Get(ctx, x.Get)
		}
		return p.c.Put(ctx, x.Put)
	}
	out, err := p.metrics(ctx, r, info, func(ctx context.Context, r any) (any, error) {
		return p.c.n.requireCacheRoute(ctx, r, info, func(ctx context.Context, r any) (any, error) {
			return p.c.n.identifyProtectedResult(ctx, r, info, h)
		})
	})
	if err != nil {
		st := status.Convert(err)
		y.Code = int32(st.Code())
		y.Err = st.Message()
	} else if x.Get != nil {
		y.Get = out.(*pb.GetResponse)
	} else {
		y.Put = out.(*pb.PutResponse)
	}
	return y
}
