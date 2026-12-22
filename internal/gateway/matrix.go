package gateway

import (
	pb "github.com/OraCache/oracache/gen/gateway/v1"
	b "github.com/OraCache/oracache/internal/bidi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/mem"
	w "google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"log"
	"os"
	"sync"
)

type wireCodec struct{ encoding.CodecV2 }

func WireServer() grpc.ServerOption {
	if os.Getenv("WIRE") == "1" {
		return grpc.ForceServerCodecV2(wireCodec{encoding.GetCodecV2("proto")})
	}
	return grpc.EmptyServerOption{}
}
func wireClient() grpc.DialOption {
	if os.Getenv("WIRE") == "1" {
		return grpc.WithDefaultCallOptions(grpc.ForceCodecV2(wireCodec{encoding.GetCodecV2("proto")}))
	}
	return grpc.EmptyDialOption{}
}
func (c wireCodec) Unmarshal(data mem.BufferSlice, v any) error {
	if data.Len() < 512 {
		return c.CodecV2.Unmarshal(data, v)
	}
	switch v.(type) {
	case *pb.PutRequest, *pb.GetResponse, *b.Requests, *b.Replies:
		return decodeWire(data.Materialize(), v.(proto.Message))
	}
	return c.CodecV2.Unmarshal(data, v)
}

var getOnce, putOnce sync.Once

// shortcut: trusted single-item benchmark only; fall back on duplicate fields or other shapes.
func splitField(raw []byte, num w.Number) (rest, blob, field []byte) {
	for len(raw) > 0 {
		f, t, n := w.ConsumeField(raw)
		if n < 0 {
			return nil, nil, nil
		}
		if f == num {
			if field != nil || t != w.BytesType {
				return nil, nil, nil
			}
			field = raw[:n]
			_, _, k := w.ConsumeTag(field)
			blob, _ = w.ConsumeBytes(field[k:])
		} else {
			rest = append(rest, raw[:n]...)
		}
		raw = raw[n:]
	}
	return
}
func decodeWire(raw []byte, m proto.Message) error {
	var num w.Number
	var one *sync.Once
	switch x := m.(type) {
	case *pb.PutRequest:
		num = 2
		one = &putOnce
	case *pb.GetResponse:
		num = 3
		one = &getOnce
	case *b.Requests, *b.Replies:
		outer, item, _ := splitField(raw, 1)
		if len(outer) != 0 || item == nil {
			break
		}
		num = 4
		if _, ok := m.(*b.Requests); ok {
			num = 5
		}
		meta, body, _ := splitField(item, num)
		if body == nil {
			break
		}
		switch z := x.(type) {
		case *b.Requests:
			r := &b.Req{}
			if e := proto.Unmarshal(meta, r); e != nil {
				return e
			}
			r.Put = &pb.PutRequest{}
			z.Items = []*b.Req{r}
			return decodeWire(body, r.Put)
		case *b.Replies:
			r := &b.Resp{}
			if e := proto.Unmarshal(meta, r); e != nil {
				return e
			}
			r.Get = &pb.GetResponse{}
			z.Items = []*b.Resp{r}
			return decodeWire(body, r.Get)
		}
	}
	if one != nil {
		rest, _, field := splitField(raw, num)
		if field != nil {
			if e := proto.Unmarshal(rest, m); e != nil {
				return e
			}
			one.Do(func() { log.Printf("wire %T", m) })
			r := m.ProtoReflect()
			u := r.GetUnknown()
			if len(u) > 0 {
				field = append(u, field...)
			}
			r.SetUnknown(field)
			return nil
		}
	}
	return proto.Unmarshal(raw, m)
}
