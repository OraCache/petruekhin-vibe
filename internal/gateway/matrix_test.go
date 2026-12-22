package gateway

import (
	"bytes"
	pb "github.com/OraCache/oracache/gen/gateway/v1"
	b "github.com/OraCache/oracache/internal/bidi"
	"google.golang.org/protobuf/proto"
	"testing"
)

func TestMatrixWire(t *testing.T) {
	d := bytes.Repeat([]byte{7}, 10000)
	q := &pb.PutRequest{Key: "hello", Data: d, ExpectedRev: proto.Uint64(0)}
	r := &pb.GetResponse{Status: 1, Data: d, Rev: 777, ServedBy: &pb.ServedBy{Region: "region-a"}}
	for _, m := range []proto.Message{q, r, &b.Requests{Items: []*b.Req{{Id: 19, Put: q, Deadline: 44}}}, &b.Replies{Items: []*b.Resp{{Id: 35, Get: r}}}} {
		raw, _ := proto.Marshal(m)
		v := m.ProtoReflect().New().Interface()
		if e := decodeWire(raw, v); e != nil {
			t.Fatal(e)
		}
		out, _ := proto.Marshal(v)
		dst := m.ProtoReflect().New().Interface()
		if proto.Unmarshal(out, dst) != nil || !proto.Equal(m, dst) {
			t.Fatal("mismatch")
		}
		switch x := v.(type) {
		case *b.Requests:
			if x.Items[0].Put.Key != "hello" || len(x.Items[0].Put.Data) > 0 {
				t.Fatal("put")
			}
		case *b.Replies:
			if len(x.Items[0].Get.Data) > 0 || x.Items[0].Get.Status != 1 {
				t.Fatal("get")
			}
		}
	}
}
