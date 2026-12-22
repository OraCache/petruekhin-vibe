package main

import (
	"context"
	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/grpc"
	"strings"
	"testing"
)

func TestTargets(t *testing.T) {
	ips := strings.Fields("127.94.0.1 127.94.0.2 127.94.0.3 127.94.0.4 127.94.0.5 127.94.0.6 127.94.0.7 127.94.0.8")
	if !valid(ips) {
		t.Fatal(ips)
	}
	for _, ip := range []string{"127.94.0.1", "10.82.10.1", "8.8.8.8", "localhost", "127.94.0.2:90", "127.0.0.1"} {
		ips[7] = ip
		if valid(ips) {
			t.Fatal(ip)
		}
	}
}

type fake struct {
	pb.CacheGatewayClient
	data []byte
}

func (f fake) Get(context.Context, *pb.GetRequest, ...grpc.CallOption) (*pb.GetResponse, error) {
	return &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_HIT, Data: f.data}, nil
}
func TestStale(t *testing.T) {
	if hit(fake{data: []byte("old")}, 1, []byte("new")) == nil {
		t.Fatal("stale hit")
	}
}
func TestStats(t *testing.T) {
	s := summary([]sample{{us: 4}, {us: 1}, {err: "unsent"}, {err: "MISS"}})
	if s.P50 != 1 || s.P99 != 4 || s.Unsent != 1 || s.Errors["MISS"] != 1 || s.OK != 2 {
		t.Fatal(s)
	}
}
