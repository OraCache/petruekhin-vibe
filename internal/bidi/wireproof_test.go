package bidi_test

import (
	"bytes"
	p "github.com/OraCache/oracache/gen/gateway/v1"
	b "github.com/OraCache/oracache/internal/bidi"
	w "google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"testing"
)

// Single-item fixture: retain the nested body, replace the envelope.
func TestWireProof(t *testing.T) {
	data := bytes.Repeat([]byte{42}, 10000)
	for _, msg := range []proto.Message{&b.Requests{Items: []*b.Req{{Id: 1, Deadline: 123, Put: &p.PutRequest{Key: "abc", Data: data}}}}, &b.Replies{Items: []*b.Resp{{Id: 2, Get: &p.GetResponse{Data: data}}}}} {
		raw, e := proto.Marshal(msg)
		if e != nil {
			t.Fatal(e)
		}
		item, n := w.ConsumeBytes(raw[1:])
		if n != len(raw)-1 {
			t.Fatal(n)
		}
		var out []byte
		for len(item) > 0 {
			f, _, k := w.ConsumeField(item)
			if k < 0 {
				t.Fatal(k)
			}
			if f != 1 {
				out = append(out, item[:k]...)
			}
			item = item[k:]
		}
		out = w.AppendVarint(w.AppendTag(out, 1, w.VarintType), 99)
		if _, ok := msg.(*b.Requests); ok {
			out = w.AppendBytes(w.AppendTag(out, 2, w.BytesType), []byte("route"))
		}
		buf := w.AppendBytes(w.AppendTag(nil, 1, w.BytesType), out)
		dst := msg.ProtoReflect().New().Interface()
		if e := proto.Unmarshal(buf, dst); e != nil {
			t.Fatal(e)
		}
		switch v := msg.(type) {
		case *b.Requests:
			v.Items[0].Id = 99
			v.Items[0].Route = []byte("route")
		case *b.Replies:
			v.Items[0].Id = 99
		}
		if !proto.Equal(msg, dst) {
			t.Fatal("mismatch")
		}
	}
}
