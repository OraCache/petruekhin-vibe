package node

import (
	"context"
	pb "github.com/OraCache/oracache/gen/gateway/v1"
	b "github.com/OraCache/oracache/internal/bidi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"testing"
	"time"
)

func TestStorageBudget(t *testing.T) {
	s := benchServer{metrics: func(c context.Context, _ any, _ *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
		d, _ := c.Deadline()
		if time.Until(d) <= 0 || time.Until(d) > time.Second {
			t.Errorf("wrong deadline %v", d)
		}
		return &pb.GetResponse{}, nil
	}}
	for _, d := range []int64{-int64(time.Second), 0, -1 << 63, time.Now().UnixNano()} {
		r := s.one(context.Background(), &b.Req{Deadline: d, Route: []byte("r"), Get: &pb.GetRequest{}}, time.Now())
		if (r.Code == int32(codes.OK)) != (d == -int64(time.Second)) {
			t.Errorf("bad result %v", r)
		}
	}
}
