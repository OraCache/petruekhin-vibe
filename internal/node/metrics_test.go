package node

import (
	"context"
	"maps"
	"net/http"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	rpb "github.com/OraCache/oracache/gen/replication/v1"
	bpb "github.com/OraCache/oracache/gen/sharding/v1"
	spb "github.com/OraCache/oracache/gen/shardraft/v1"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRaftCommandApplyMetrics(t *testing.T) {
	n, err := New(Config{
		NodeID: "metrics-node", Region: "a", GroupID: "metrics-group", PeerID: 1,
		Peers:    []Peer{{ID: 1, NodeID: "metrics-node", ClientAddr: "unused", RaftURL: "http://127.0.0.1/raft"}},
		GRPCAddr: "127.0.0.1:0", RaftAddr: "127.0.0.1:0", TickInterval: 10 * time.Millisecond, ElectionTicks: 5,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- n.Run(ctx) }()
	t.Cleanup(func() {
		n.Close()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	for !n.Status().Ready {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}

	const key = "not-a-metric-label"
	put, err := n.inst.Put(ctx, &pb.PutRequest{Key: key, Data: []byte("value")})
	if err != nil || put.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
		t.Fatalf("put: %v, %v", put, err)
	}
	if _, err := n.inst.TouchBatch(ctx, &spb.TouchBatchRequest{
		Touches: []*spb.KeyTouch{{Key: key, ObservedRev: put.Rev}}, ExpiresAtUnixMs: time.Now().Add(time.Hour).UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := n.inst.Expire(ctx, &spb.ExpireRequest{CutoffUnixMs: 1, Limit: 1}); err != nil {
		t.Fatal(err)
	}
	// Valid proposals rejected by the FSM still consumed time on the owner loop.
	if err := n.inst.AckOutbox(ctx, "b", 1, 0); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("ack: %v", err)
	}
	if _, err := n.inst.Replicate(ctx, &rpb.ReplicateRequest{
		SourceRegion: "b", TargetRegion: "a", StreamId: "b/0/test", Entry: &rpb.Entry{Id: 1, Key: key},
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("replicate: %v", err)
	}
	for _, cmd := range []*bpb.Command{
		{Request: &bpb.Command_Put{Put: &pb.PutRequest{Key: key}}},
		{Request: &bpb.Command_Ack{Ack: &bpb.Ack{}}},
		{Request: &bpb.Command_Replicate{Replicate: &bpb.EventBatch{}}},
		{Request: &bpb.Command_Control{Control: &bpb.Control{}}},
	} {
		if _, err := n.inst.ApplyBucket(ctx, cmd); status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("bucket command: %v", err)
		}
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+n.RaftAddr()+"/metrics", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatal(resp.Status)
	}
	parser := expfmt.NewTextParser(model.LegacyValidation)
	families, err := parser.TextToMetricFamilies(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"oracache_raft_transport_queue_drops_total", "oracache_raft_transport_queue_dropped_bytes_total"} {
		samples := families[name].GetMetric()
		if len(samples) != 1 || samples[0].Counter == nil || samples[0].Counter.GetValue() != 0 {
			t.Fatalf("missing or nonzero idle counter %s", name)
		}
	}
	got := map[string]uint64{}
	for _, m := range families["oracache_raft_command_apply_duration_seconds"].GetMetric() {
		labels := map[string]string{}
		for _, label := range m.Label {
			labels[label.GetName()] = label.GetValue()
		}
		h := m.GetHistogram()
		if len(labels) != 4 || labels["node_id"] != "metrics-node" || labels["partition"] != "0" || labels["region"] != "a" || h.GetSampleSum() <= 0 {
			t.Fatalf("unexpected histogram: %v", m)
		}
		got[labels["command"]] = h.GetSampleCount()
	}
	if got["expire"] > 1 { // The TTL worker can also propose expiry.
		got["expire"] = 1
	}
	want := map[string]uint64{"write": 2, "touch": 1, "expire": 1, "ack": 2, "replicate": 2}
	if !maps.Equal(got, want) {
		t.Fatalf("command histogram counts: got %v, want %v", got, want)
	}
	const applied = 9 // Includes the uncategorized bucket control command.
	for _, m := range families["oracache_raft_stage_duration_seconds"].GetMetric() {
		for _, label := range m.Label {
			if label.GetName() == "stage" && label.GetValue() == "apply" && m.GetHistogram().GetSampleCount() >= applied {
				return
			}
		}
	}
	t.Fatal("aggregate apply histogram did not record all commands")
}
