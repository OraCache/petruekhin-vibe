package gateway

import (
	"context"
	pb "github.com/OraCache/oracache/gen/gateway/v1"
	b "github.com/OraCache/oracache/internal/bidi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

type cutPipe struct {
	b.UnimplementedPipeServer
	puts   atomic.Int32
	budget atomic.Int64
}

func (p *cutPipe) Run(s b.Pipe_RunServer) error {
	for {
		a, e := s.Recv()
		if e != nil {
			return e
		}
		x := a.Items[0]
		if x.Put != nil {
			p.puts.Add(1)
			return status.Error(codes.Unavailable, "lost reply")
		}
		p.budget.Store(x.Deadline)
		if e = s.Send(&b.Replies{Items: []*b.Resp{{Id: x.Id, Get: &pb.GetResponse{}}}}); e != nil {
			return e
		}
	}
}
func TestPipeRecovery(t *testing.T) {
	old := batch
	batch = 1
	defer func() { batch = old }()
	l, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	srv := grpc.NewServer()
	defer srv.Stop()
	p := new(cutPipe)
	b.RegisterPipeServer(srv, p)
	go srv.Serve(l)
	f := new(Forwarder)
	defer f.Close()
	client := func() pb.CacheGatewayClient {
		c, e := f.client(l.Addr().String())
		if e != nil {
			t.Fatal(e)
		}
		return c
	}
	ctx, cancel := context.WithTimeout(metadata.AppendToOutgoingContext(context.Background(), "oracache-route-bin", "route"), 2*time.Second)
	defer cancel()
	get := func() {
		t.Helper()
		if _, e := client().Get(ctx, &pb.GetRequest{}); e != nil {
			t.Fatal(e)
		}
	}
	get()
	if d := p.budget.Load(); d >= 0 || d < -int64(2*time.Second) {
		t.Errorf("not relative: %d", d)
	}
	if _, e := client().Put(ctx, &pb.PutRequest{}); status.Code(e) != codes.Unavailable {
		t.Fatal(e)
	}
	get()
	if p.puts.Load() != 1 {
		t.Fatal("PUT replayed")
	}
}
