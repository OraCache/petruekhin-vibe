package main

import (
	"bufio"
	"bytes"
	"context"
	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/grpc"
	"strings"
	"testing"
)

func (f fake) Put(context.Context, *pb.PutRequest, ...grpc.CallOption) (*pb.PutResponse, error) {
	return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_OK}, nil
}

type tracked struct {
	fake
	reads int
}

func (f *tracked) Get(c context.Context, r *pb.GetRequest, o ...grpc.CallOption) (*pb.GetResponse, error) {
	f.reads++
	return f.fake.Get(c, r, o...)
}
func TestOneBarrier(t *testing.T) {
	b := &tracked{fake: fake{data: []byte("ok")}}
	warm([]client{b}, b, 769, b.data)
	if b.reads != 1 {
		t.Fatal(b.reads)
	}
}
func TestPhase(t *testing.T) {
	var raw bytes.Buffer
	data := make([]byte, 10000)
	clients := []client{fake{data: data}}
	warm(clients, clients[0], 385, data)
	if !measure(bufio.NewWriter(&raw), "test", clients, 385, 1, 1, data) || strings.Count(raw.String(), ",GET,") != 20 || strings.Count(raw.String(), ",PUT,") != 1 {
		t.Fatal(raw.String())
	}
}
