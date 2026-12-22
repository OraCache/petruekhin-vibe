package gateway

import (
	"context"
	pb "github.com/OraCache/oracache/gen/gateway/v1"
	b "github.com/OraCache/oracache/internal/bidi"
	"google.golang.org/grpc"
	"testing"
	"time"
)

func TestRelativeBudget(t *testing.T) {
	s := benchServer{metrics: func(c context.Context, _ any, _ *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
		d, _ := c.Deadline()
		if time.Until(d) <= 0 || time.Until(d) > time.Second {
			t.Fatal("wrong budget")
		}
		return &pb.GetResponse{}, nil
	}}
	s.one(context.Background(), &b.Req{Deadline: -int64(time.Second), Get: &pb.GetRequest{}})
}
