package main

import (
	"context"
	pb "github.com/OraCache/oracache/gen/gateway/v1"
	s "github.com/OraCache/oracache/gen/sharding/v1"
	"google.golang.org/grpc"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

type testGateway struct {
	pb.CacheGatewayClient
	reads, writes atomic.Int64
}

func (g *testGateway) Get(_ context.Context, r *pb.GetRequest, _ ...grpc.CallOption) (*pb.GetResponse, error) {
	g.reads.Add(1)
	return &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_HIT, Data: value(r.Key)}, nil
}
func (g *testGateway) Put(_ context.Context, r *pb.PutRequest, _ ...grpc.CallOption) (*pb.PutResponse, error) {
	g.writes.Add(1)
	if r.ExpectedRev != nil || len(r.Data) != 10000 {
		return &pb.PutResponse{}, nil
	}
	return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_OK}, nil
}
func TestLoad(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now().Add(time.Second)
		clients := make([]pb.CacheGatewayClient, legacyGateways)
		for i := range clients {
			clients[i] = &testGateway{}
		}
		plan := loadPlan{gateways: len(clients), workers: 1, rates: [2]int{10000, 2000}}
		out := measure(clients, plan, 100, 1, 42, start)
		g, p := summary(out[0]), summary(out[1])
		for i, c := range clients {
			gw := c.(*testGateway)
			if gw.reads.Load() != 2000 || gw.writes.Load() != 400 {
				t.Fatalf("gateway %d: GET=%d PUT=%d", i, gw.reads.Load(), gw.writes.Load())
			}
		}
		if g.OK != 10000 || p.OK != 2000 || time.Since(start) < 999*time.Millisecond {
			t.Fatal(g, p, time.Since(start))
		}
		plan.rates[1] = 2500
		out = measure(clients, plan, 100, 1, 42, start.Add(-time.Second))
		g, p = summary(out[0]), summary(out[1])
		if g.UnsentLate != 10000 || p.UnsentLate != 2500 {
			t.Fatal(g, p)
		}
	})
}
func TestSummary(t *testing.T) {
	s := summary([]sample{{us: 20}, {us: 10}, {err: "wrong_value"}, {err: "unsent_limit"}, {err: "unsent_late"}})
	if s.OK != 2 || s.P99 != 20 || s.Errors["wrong_value"] != 1 || s.Unsent != 2 || s.UnsentLimit != 1 || s.UnsentLate != 1 {
		t.Fatal(s)
	}
}
func testNodes(gateways int) nodes {
	n := nodes{"cp": "127.0.0.1"}
	add := func(name string) { n[name] = "127.0.0." + strconv.Itoa(len(n)+1) }
	for _, side := range []string{"a", "b"} {
		for _, suffix := range []string{"", "2", "3", "4", "5"} {
			add("gw" + suffix + "-" + side)
			add("load" + suffix + "-" + side)
		}
		for i := range 8 {
			for p := 1; p <= 3; p++ {
				add(replica(side, i, p))
			}
		}
		for i := 6; i <= gateways; i++ {
			add("gw" + strconv.Itoa(i) + "-" + side)
		}
	}
	return n
}
func TestNodes(t *testing.T) {
	n := testNodes(5)
	if err := n.validate(false); err != nil {
		t.Fatal(err)
	}
	if n.validate(true) == nil {
		t.Fatal("accepted 69 hosts in ratio mode")
	}
	n = testNodes(10)
	if len(n) != 79 {
		t.Fatal(len(n))
	}
	if err := n.validate(true); err != nil {
		t.Fatal(err)
	}
	n["gw5-b"] = n["gw-a"]
	if n.validate(true) == nil {
		t.Fatal("accepted duplicate gateway")
	}
	delete(n, "gw5-b")
	n["gw1-b"] = "127.0.0.100"
	if n.validate(true) == nil {
		t.Fatal("accepted misnamed gateway")
	}
}

func testTopology() *s.Topology {
	top := &s.Topology{MasterRegion: "region-a", Current: map[string]*s.RegionMap{"region-a": {}, "region-b": {}}}
	for i := range 128 {
		id := strconv.Itoa(i % 8)
		top.Target = append(top.Target, id)
		for region, m := range top.Current {
			m.Buckets = append(m.Buckets, &s.Route{ShardId: id, GroupId: region + "/shard-" + id + "/replication-1"})
		}
	}
	return top
}
func TestStable(t *testing.T) {
	top := testTopology()
	if !stable(top, 8) {
		t.Fatal("balanced map rejected")
	}
	top.Current["region-b"].Buckets[0].ShardId = "2"
	if stable(top, 8) {
		t.Fatal("accepted lagging region")
	}
}
func TestMetrics(t *testing.T) {
	const keys = `oracache_storage_keys{node_id="a-0-1"} 1.25e+06` + "\n"
	const pending = `oracache_replication_outbox_pending{node_id="a-0-1"} `
	for _, tc := range []struct {
		text       string
		source, ok bool
	}{{keys, false, true}, {keys, true, false}, {keys + pending + "0", true, true}, {keys + pending + "1", true, false}, {pending + "0", true, false}} {
		if err := metrics(strings.NewReader(tc.text), 1250000, tc.source); (err == nil) != tc.ok {
			t.Errorf("%+v: %v", tc, err)
		}
	}
}

type slowGateway struct{ testGateway }

func (s *slowGateway) Get(ctx context.Context, r *pb.GetRequest, opts ...grpc.CallOption) (*pb.GetResponse, error) {
	time.Sleep(500 * time.Millisecond)
	return s.testGateway.Get(ctx, r, opts...)
}
func TestHalfSecondBacklog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		plan := loadPlan{gateways: 1, workers: 1, rates: [2]int{10000, 3000}}
		out := measure([]pb.CacheGatewayClient{&slowGateway{}}, plan, 100, 1, 42, time.Now())
		g, p := summary(out[0]), summary(out[1])
		if g.OK != 10000 || p.OK != 3000 {
			t.Fatal(g, p)
		}
	})
}
