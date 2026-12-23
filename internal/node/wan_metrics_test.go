package node

import (
	"context"
	"maps"
	"net"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	rpb "github.com/OraCache/oracache/gen/replication/v1"
	"github.com/OraCache/oracache/internal/cpagent"
	"github.com/OraCache/oracache/internal/cpconfig"
	"github.com/OraCache/oracache/internal/cpconfig/cpconfigtest"
	"github.com/OraCache/oracache/internal/partition"
	"github.com/OraCache/oracache/internal/replication"
	"github.com/OraCache/oracache/internal/store"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type retryReceiver struct {
	rpb.UnimplementedReplicationServiceServer
	calls atomic.Int32
}

func (s *retryReceiver) Replicate(context.Context, *rpb.ReplicateRequest) (*rpb.ReplicateResponse, error) {
	switch s.calls.Add(1) {
	case 1:
		return nil, status.Error(codes.Unavailable, "retry")
	case 2:
		return &rpb.ReplicateResponse{}, nil // short ACK
	default:
		return &rpb.ReplicateResponse{AppliedId: 1}, nil
	}
}

func TestBucketWANMetrics(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	rpb.RegisterReplicationServiceServer(server, &retryReceiver{})
	go server.Serve(lis)
	defer server.Stop()
	n, err := New(Config{NodeID: "eu-1", Region: "eu", GroupID: "eu0", PeerID: 1,
		Peers:    []Peer{{ID: 1, NodeID: "eu-1", ClientAddr: "unused", RaftURL: "http://127.0.0.1/raft"}},
		GRPCAddr: "127.0.0.1:0", RaftAddr: "127.0.0.1:0", TickInterval: 10 * time.Millisecond, ElectionTicks: 5,
		CPAddr: "127.0.0.1:1", BucketRouting: true, ReplicationParallelism: 8,
		Store:       store.Config{MaxBytes: 4 << 20, MaxValueBytes: 512 << 10},
		Replication: replication.Config{TargetRegions: []string{"us"}, OutboxLimit: 2}})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	cfg := cpconfigtest.ConfigWithCount(1, 1)
	cfg.Nodes[2].Address = lis.Addr().String()
	cfg.Partitions[1].ReplicaNodeIDs = []string{"us-1"}
	holder := cpconfig.NewHolder()
	if err := holder.Apply(cfg); err != nil {
		t.Fatal(err)
	}
	n.agent, err = cpagent.New(cpagent.Options{NodeID: "eu-1", Region: "eu", Client: noControlPlaneIO{}, Statuses: n, Holder: holder})
	if err != nil {
		t.Fatal(err)
	}
	go n.inst.Run(ctx)
	waitForCacheRouting(t, ctx, "leader", func() bool { return n.Status().Ready })
	put := func(key string, size int, want codes.Code) {
		t.Helper()
		resp, err := n.inst.Put(ctx, &pb.PutRequest{Key: key, Data: make([]byte, size)})
		if status.Code(err) != want || (err == nil && resp.GetStatus() != pb.PutStatus_PUT_STATUS_OK) {
			t.Fatal(resp, err)
		}
	}
	put("1187", 300<<10, codes.OK)
	put("1187", 300<<10, codes.ResourceExhausted)
	put("1329", 1, codes.OK)
	put("1329", 1, codes.ResourceExhausted)
	put("1187", 300<<10, codes.ResourceExhausted)
	_, _, ack, err := (&bucketSource{Node: n}).Next(ctx, [partition.DefaultCount]byte{})
	if err != nil || ack == nil {
		t.Fatal("missing batch", err)
	}
	stopped, stop := context.WithCancel(ctx)
	stop()
	if ack(stopped) == nil {
		t.Fatal("cancelled ACK succeeded")
	}
	done := make(chan struct{})
	go func() { n.senders[0].Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()
	waitForCacheRouting(t, ctx, "both ACKs", func() bool { return n.bucketPending.Load() == 0 })
	cancel()
	<-done
	w := httptest.NewRecorder()
	n.httpSrv.Handler.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	parser := expfmt.NewTextParser(model.LegacyValidation)
	families, err := parser.TextToMetricFamilies(w.Body)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]uint64{}
	for _, name := range []string{"oracache_replication_outbox_rejections_total", "oracache_replication_bucket_duration_seconds"} {
		for _, m := range families[name].GetMetric() {
			labels := map[string]string{}
			for _, l := range m.Label {
				labels[l.GetName()] = l.GetValue()
			}
			if m.Counter != nil {
				got[labels["reason"]] = uint64(m.Counter.GetValue())
			} else {
				h := m.GetHistogram()
				if h.GetSampleSum() <= 0 {
					t.Errorf("empty histogram %v", labels)
				}
				got[labels["stage"]+"/"+labels["outcome"]] = h.GetSampleCount()
			}
		}
	}
	want := map[string]uint64{"events": 1, "bucket_bytes": 1, "both": 1, "delivery/error": 2, "delivery/ok": 2, "ack/error": 1, "ack/ok": 2}
	if !maps.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}
