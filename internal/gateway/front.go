package gateway

import (
	"context"
	pb "github.com/OraCache/oracache/gen/gateway/v1"
	b "github.com/OraCache/oracache/internal/bidi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"time"
)

type benchServer struct {
	b.UnimplementedPipeServer
	c       *Forwarder
	metrics grpc.UnaryServerInterceptor
}

func RegisterFront(s *grpc.Server, c *Forwarder, m grpc.UnaryServerInterceptor) {
	if batch > 0 {
		b.RegisterPipeServer(s, &benchServer{c: c, metrics: m})
	}
}
func (p *benchServer) Run(s b.Pipe_RunServer) error {
	ctx, cancel := context.WithCancel(s.Context())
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
			for _, x := range a.Items {
				select {
				case sem <- struct{}{}:
				case <-ctx.Done():
					return
				}
				go func() {
					defer func() { <-sem }()
					y := p.one(ctx, x)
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
func (p *benchServer) one(ctx context.Context, x *b.Req) *b.Resp {
	y := &b.Resp{Id: x.Id}
	if len(x.Route) != 0 || (x.Get == nil) == (x.Put == nil) {
		y.Code = int32(codes.InvalidArgument)
		return y
	}
	// shortcut: negative nanoseconds denote remaining time on the test front stream only.
	if x.Deadline < -int64(10*time.Second) {
		y.Code = int32(codes.InvalidArgument)
		return y
	}
	end := time.Unix(0, x.Deadline)
	if x.Deadline < 0 {
		end = time.Now().Add(time.Duration(-x.Deadline))
	}
	ctx, cancel := context.WithDeadline(ctx, end)
	defer cancel()
	ctx = metadata.NewIncomingContext(ctx, metadata.MD{})
	var r any = x.Get
	method := pb.CacheGateway_Get_FullMethodName
	if x.Put != nil {
		method = pb.CacheGateway_Put_FullMethodName
		r = x.Put
	}
	info := &grpc.UnaryServerInfo{Server: p.c, FullMethod: method}
	h := func(ctx context.Context, _ any) (any, error) {
		if x.Get != nil {
			return p.c.Get(ctx, x.Get)
		}
		return p.c.Put(ctx, x.Put)
	}
	out, err := p.metrics(ctx, r, info, func(ctx context.Context, r any) (any, error) { return h(ctx, r) })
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
