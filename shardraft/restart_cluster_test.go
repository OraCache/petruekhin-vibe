package shardraft_test

import (
	"testing"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/cache"
	"github.com/OraCache/oracache/shardraft"
)

func TestRestartLeaderServesSnapshotToLearnedPeer(t *testing.T) {
	cfg := testConfig(1, 1)
	cfg.RestartPath = t.TempDir() + "/leader"
	start := func() *cluster {
		c := &cluster{network: shardraft.NewMemoryNetwork()}
		n, err := shardraft.NewInstance(cfg, shardraft.AdaptCache(cache.New()), c.network)
		if err != nil {
			t.Fatal(err)
		}
		if err = c.network.Register(n); err != nil {
			t.Fatal(err)
		}
		c.nodes = append(c.nodes, n)
		runNode(t, n)
		return c
	}
	leader := start().leader(t, 0)
	before := put(t, leader, "before", "saved")
	peer := shardraft.Peer{ID: 4, Address: "node-4:50051"}
	if _, err := leader.AddLearner(t.Context(), "join", peer); err != nil {
		t.Fatal(err)
	}
	leader.Close()
	if err := leader.SaveRestart(); err != nil {
		t.Fatal(err)
	}
	c := start()
	leader = c.leader(t, 0)
	_, backend := joinNode(t, c, 4, 1000)
	put(t, leader, "after", "live")
	eventually(t, "restored snapshot and new log replicated", func() bool {
		a, _ := backend.Get(t.Context(), &pb.GetRequest{Key: "before"})
		b, _ := backend.Get(t.Context(), &pb.GetRequest{Key: "after"})
		return a.GetRev() == before.Rev && string(a.GetData()) == "saved" && string(b.GetData()) == "live"
	})
}
