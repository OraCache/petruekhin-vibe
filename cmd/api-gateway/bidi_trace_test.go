package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/store"
	sdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/metadata"
)

func TestBidiItemTrace(t *testing.T) {
	// Both endpoints read BENCH_BATCH at package initialization.
	if os.Getenv("BENCH_BATCH") != "1" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestBidiItemTrace$")
		cmd.Env = append(os.Environ(), "BENCH_BATCH=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v: %s", err, out)
		}
		return
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	spans := tracetest.NewSpanRecorder()
	tp := sdk.NewTracerProvider(sdk.WithSpanProcessor(spans), sdk.WithSampler(sdk.ParentBased(sdk.AlwaysSample())))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	conn, _, _, _ := startTracedShardingCluster(t, ctx, store.Config{}, store.Config{}, time.Minute, false, tp)
	c := pb.NewCacheGatewayClient(conn)
	// Same explicit W3C sampling as the ycbench probe; seed without sampling.
	probe := func(id int, flags string) context.Context {
		return metadata.AppendToOutgoingContext(ctx, "traceparent", fmt.Sprintf("00-%032x-0000000000000001-%s", id, flags))
	}
	put := func(ctx context.Context) {
		got, err := c.Put(ctx, &pb.PutRequest{Key: "probe", Data: []byte("ok")})
		if err != nil || got.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
			t.Errorf("PUT: %v %v", got, err)
		}
	}
	put(probe(3, "00"))
	var wg sync.WaitGroup
	wg.Go(func() {
		got, err := c.Get(probe(1, "01"), &pb.GetRequest{Key: "probe"})
		if err != nil || string(got.GetData()) != "ok" {
			t.Errorf("GET: %v %v", got, err)
		}
	})
	wg.Go(func() { put(probe(2, "01")) })
	wg.Wait()
	pipes, results := 0, 0
	for _, s := range spans.Started() {
		if s.Name() == "raft.result" {
			results++
		}
		if s.Name() == "bench.Pipe/Run" && s.SpanKind() == trace.SpanKindServer {
			pipes++
		}
	}
	if pipes != 1 || results != 2 {
		t.Fatalf("got %d storage streams, %d traced Raft calls; want 1 and 2", pipes, results)
	}
	for i, method := range []string{pb.CacheGateway_Get_FullMethodName, pb.CacheGateway_Put_FullMethodName} {
		id := fmt.Sprintf("%032x", i+1)
		byName := map[string]sdk.ReadOnlySpan{}
		for _, s := range spans.Started() {
			if s.SpanContext().TraceID().String() == id {
				if byName[s.Name()] != nil {
					t.Fatalf("duplicate %s in %s", s.Name(), id)
				}
				byName[s.Name()] = s
			}
		}
		upstream, client, server, raft := byName[method[1:]], byName["bidi.request"], byName["bidi.handle"], byName["raft.result"]
		if upstream == nil || client == nil || server == nil || raft == nil {
			t.Fatalf("%s trace %s: got %v", method, id, byName)
		}
		if client.SpanKind() != trace.SpanKindClient || server.SpanKind() != trace.SpanKindServer ||
			client.Parent().SpanID() != upstream.SpanContext().SpanID() ||
			server.Parent().SpanID() != client.SpanContext().SpanID() || !server.Parent().IsRemote() ||
			raft.Parent().SpanID() != server.SpanContext().SpanID() {
			t.Fatalf("broken parent chain for %s", method)
		}
		if client.EndTime().IsZero() || server.EndTime().IsZero() || len(client.Events()) != 0 || len(server.Events()) != 0 {
			t.Fatalf("unfinished or synthetic bidi events for %s", method)
		}
		if len(server.Attributes()) != 1 || server.Attributes()[0].Value.AsString() != method {
			t.Fatalf("wrong storage method for %s: %v", id, server.Attributes())
		}
	}
}
