package gateway

import (
	"context"
	pb "github.com/OraCache/oracache/gen/gateway/v1"
	b "github.com/OraCache/oracache/internal/bidi"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"log"
	"os"
	"strconv"
	"sync"
	"time"
)

var batch, _ = strconv.Atoi(os.Getenv("BENCH_BATCH"))

type queuedCall struct {
	ctx context.Context
	req *b.Req
}
type streamCl struct {
	pb.CacheGatewayClient
	s      b.Pipe_RunClient
	q      chan queuedCall
	mu     sync.Mutex
	seq    uint64
	wait   map[uint64]chan *b.Resp
	cancel context.CancelFunc
}

func (f *Forwarder) wrap(c *grpc.ClientConn) (pb.CacheGatewayClient, error) {
	base := pb.NewCacheGatewayClient(c)
	if batch == 0 {
		return base, nil
	}
	if f.pipes == nil {
		f.pipes = map[*grpc.ClientConn]*streamCl{}
	}
	if p := f.pipes[c]; p != nil && p.s.Context().Err() == nil {
		return p, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	s, e := b.NewPipeClient(c).Run(ctx)
	if e != nil {
		cancel()
		return nil, e
	}
	p := &streamCl{CacheGatewayClient: base, s: s, q: make(chan queuedCall, 4096), wait: map[uint64]chan *b.Resp{}, cancel: cancel}
	f.pipes[c] = p
	go p.send()
	go p.recv()
	return p, nil
}
func (p *streamCl) send() {
	defer p.cancel()
	count := 0
	for {
		select {
		case <-p.s.Context().Done():
			return
		case x := <-p.q:
			n := min(len(p.q)+1, batch)
			a := make([]*b.Req, 0, n)
			for i := range n {
				if i > 0 {
					x = <-p.q
				}
				if x.ctx.Err() != nil {
					continue
				}
				d, _ := x.ctx.Deadline()
				left := time.Until(d)
				if left <= 0 {
					continue
				}
				// Negative nanoseconds distinguish remaining time from historical Unix timestamps.
				x.req.Deadline = -int64(min(left, 10*time.Second))
				a = append(a, x.req)
			}
			if len(a) == 0 {
				continue
			}
			if e := p.s.Send(&b.Requests{Items: a}); e != nil {
				log.Print(e)
				return
			}
			count += len(a)
			if count >= 10000 {
				log.Print("sent ", len(a))
				count -= 10000
			}
		}
	}
}
func (p *streamCl) recv() {
	defer p.cancel()
	var items, sends, replies, prev int
	for {
		r, e := p.s.Recv()
		if e != nil {
			log.Print(e)
			return
		}
		sends++
		p.mu.Lock()
		for _, y := range r.Items {
			if w := p.wait[y.Id]; w != nil {
				delete(p.wait, y.Id)
				w <- y
			}
			if int(y.Id) < prev {
				replies++
			}
			prev = int(y.Id)
		}
		p.mu.Unlock()
		items += len(r.Items)
		if items >= 10000 {
			log.Printf("received items=%d messages=%d reorder=%d", items, sends, replies)
			items, sends, replies = 0, 0, 0
		}
	}
}
func (p *streamCl) call(ctx context.Context, x *b.Req) (*b.Resp, error) {
	m, _ := metadata.FromOutgoingContext(ctx)
	v := m.Get("oracache-route-bin")
	if len(v) != 1 {
		return nil, status.Error(codes.Internal, "route missing")
	}
	x.Route = []byte(v[0])
	if parent := trace.SpanFromContext(ctx); parent.SpanContext().IsSampled() {
		tracer := parent.TracerProvider().Tracer("oracache/bidi")
		child, span := tracer.Start(ctx, "bidi.request", trace.WithSpanKind(trace.SpanKindClient))
		defer span.End()
		carrier := propagation.MapCarrier{}
		propagation.TraceContext{}.Inject(child, carrier)
		x.Traceparent, x.Tracestate = carrier["traceparent"], carrier["tracestate"]
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
	}
	w := make(chan *b.Resp, 1)
	p.mu.Lock()
	p.seq++
	x.Id = p.seq
	p.wait[x.Id] = w
	p.mu.Unlock()
	defer func() { p.mu.Lock(); delete(p.wait, x.Id); p.mu.Unlock() }()
	done := p.s.Context().Done()
	select {
	case p.q <- queuedCall{ctx, x}:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-done:
		return nil, status.Error(codes.Unavailable, "closed")
	}
	select {
	case y := <-w:
		return y, status.Error(codes.Code(y.Code), y.Err)
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-done:
		return nil, status.Error(codes.Unavailable, "closed")
	}
}
func (p *streamCl) Get(ctx context.Context, r *pb.GetRequest, _ ...grpc.CallOption) (*pb.GetResponse, error) {
	y, e := p.call(ctx, &b.Req{Get: r})
	return y.GetGet(), e
}
func (p *streamCl) Put(ctx context.Context, r *pb.PutRequest, _ ...grpc.CallOption) (*pb.PutResponse, error) {
	y, e := p.call(ctx, &b.Req{Put: r})
	return y.GetPut(), e
}
