package node_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/internal/sharding"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/shardraft"
	"go.etcd.io/raft/v3"
)

const slowSnapshotRate = 8 << 20 // bytes/s

type pacedSnapshotBody struct {
	io.ReadCloser
	ctx    context.Context
	bytes  atomic.Int64
	prefix [4]byte
	frame  atomic.Int64
}

func (b *pacedSnapshotBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p[:min(len(p), 32<<10)])
	if n == 0 {
		return n, err
	}
	off := b.bytes.Load()
	if off < 4 {
		copy(b.prefix[off:], p[:n])
		if off+int64(n) >= 4 {
			b.frame.Store(4 + int64(binary.BigEndian.Uint32(b.prefix[:])))
		}
	}
	// Pace before handing each chunk to the socket, not after sending it.
	timer := time.NewTimer(time.Duration(n) * time.Second / slowSnapshotRate)
	defer timer.Stop()
	select {
	case <-timer.C:
		b.bytes.Add(int64(n))
		return n, err
	case <-b.ctx.Done():
		return 0, b.ctx.Err()
	}
}

type slowSnapshotResult struct {
	image, body, declared int64
	elapsed               time.Duration
	status                int
	err                   error
}

type slowSnapshotTransport struct {
	base     http.RoundTripper
	started  chan struct{}
	result   chan slowSnapshotResult
	attempts atomic.Int32
}

func (h *slowSnapshotTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Header.Get("X-Oracache-Raft-Snapshot") == "" {
		return h.base.RoundTrip(req)
	}
	start := time.Now()
	b := &pacedSnapshotBody{ReadCloser: req.Body, ctx: req.Context()}
	req = req.Clone(req.Context())
	req.Body = b
	first := h.attempts.Add(1) == 1
	if first {
		close(h.started)
	}
	resp, err := h.base.RoundTrip(req)
	if first {
		r := slowSnapshotResult{declared: req.ContentLength, err: err, elapsed: time.Since(start), body: b.bytes.Load()}
		if err == nil && resp.StatusCode == http.StatusNoContent {
			// The receiver only returns 204 after reading the entire body.
			r.image = r.body - b.frame.Load()
		}
		if resp != nil {
			r.status = resp.StatusCode
		}
		h.result <- r
	}
	return resp, err
}

// ORACACHE_SLOW_SNAPSHOT=1 go test -v -count=1 ./internal/node -run '^TestHTTPSlowDiskSnapshot$'
func TestHTTPSlowDiskSnapshot(t *testing.T) {
	if os.Getenv("ORACACHE_SLOW_SNAPSHOT") != "1" {
		t.Skip("set ORACACHE_SLOW_SNAPSHOT=1")
	}
	const (
		valueBytes     = 512 << 10
		versions       = 288
		sendTimeout    = 250 * time.Millisecond
		snapshotBudget = 60 * time.Second
		group          = "r/s0/slow-disk"
	)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	base := &http.Transport{}
	t.Cleanup(base.CloseIdleConnections)
	slow := &slowSnapshotTransport{base: base, started: make(chan struct{}), result: make(chan slowSnapshotResult, 1)}
	var members [3]httpMember
	peers := make([]shardraft.Peer, len(members))
	addrs := make(map[uint64]string)
	for i := range members {
		srv := httptest.NewUnstartedServer(nil)
		t.Cleanup(srv.Close)
		members[i].srv = srv
		id := uint64(i + 1)
		addr := "http://" + srv.Listener.Addr().String() + "/raft"
		peers[i] = shardraft.Peer{ID: id, NodeID: fmt.Sprintf("n%d", id), Address: fmt.Sprintf("n%d:50051", id), RaftAddress: addr}
		addrs[id] = addr
	}
	for i := range members {
		m := &members[i]
		transport, err := shardraft.NewHTTPTransport(addrs, &http.Client{Transport: slow, Timeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		m.store, err = store.New(store.Config{MaxVersions: 3, MaxBytes: 192 << 20, MaxValueBytes: valueBytes})
		if err != nil {
			t.Fatal(err)
		}
		cfg := shardraft.Config{
			RegionID: "r", GroupID: group, PeerID: peers[i].ID, Peers: peers,
			SendTimeout: sendTimeout, SnapshotSendTimeout: snapshotBudget,
			SnapshotEntries: versions + 16, RetainEntries: new(uint64),
			Logger: &raft.DefaultLogger{Logger: log.New(io.Discard, "", 0)},
		}
		if i == 2 {
			cfg.SnapshotDir = t.TempDir()
		}
		machine := sharding.NewMachine(m.store, &spb.Group{GroupId: group, Region: "r", MasterRegion: "r", ShardId: "0"}, 0, nil)
		m.inst, err = shardraft.NewInstance(cfg, machine, transport)
		if err != nil {
			t.Fatal(err)
		}
		m.srv.Config.Handler = m.inst.RaftHandler()
		m.srv.Start()
		m.run = func() {
			done := make(chan error, 1)
			go func() { done <- m.inst.Run(ctx) }()
			t.Cleanup(func() {
				m.inst.Close()
				if err := <-done; err != nil {
					t.Errorf("peer %d: %v", i+1, err)
				}
			})
		}
	}
	members[0].run()
	members[1].run()
	var leader *httpMember
	waitFor(t, "leader", func() bool {
		for i := range members[:2] {
			if s := members[i].inst.Status(); s.Ready && s.Role == "StateLeader" {
				leader = &members[i]
				return true
			}
		}
		return false
	})
	put := func(key string, data []byte) uint64 {
		t.Helper()
		r, err := leader.inst.Put(ctx, &pb.PutRequest{Key: key, Data: data})
		if err != nil || r.GetStatus() != pb.PutStatus_PUT_STATUS_OK || r.GetRev() == 0 {
			t.Fatalf("put %s: %v %v", key, r, err)
		}
		return r.GetRev()
	}
	data := make([]byte, valueBytes)
	var revs [versions]uint64
	seedKey := func(i int) string { return fmt.Sprintf("seed-%03d", i/2) }
	rng := rand.New(rand.NewSource(1))
	for i := range revs {
		_, _ = rng.Read(data)
		revs[i] = put(seedKey(i), data)
	}
	for range 16 {
		put("checkpoint-trigger", []byte("pad"))
	}
	waitFor(t, "leader checkpoint", func() bool { return leader.inst.Status().SnapshotIndex != 0 })
	cut := leader.inst.Status().SnapshotIndex

	lagging := &members[2]
	lagging.run()
	select {
	case <-slow.started:
	case <-time.After(10 * time.Second):
		t.Fatal("no HTTP snapshot started")
	}
	tail := []byte("committed during transfer")
	tailRev := put("tail", tail)
	if s := lagging.inst.Status(); s.SnapshotIndex != 0 {
		t.Fatalf("snapshot appeared before the tail write: %+v", s)
	}
	select {
	case r := <-slow.result:
		if r.err != nil || r.status != http.StatusNoContent || r.body != r.declared || r.image >= r.body || r.image < 128<<20 || r.image > 256<<20 || r.elapsed <= 60*sendTimeout || r.elapsed < time.Duration(r.body)*time.Second/slowSnapshotRate {
			t.Fatalf("snapshot transfer: %+v", r)
		}
		t.Logf("image=%d bytes, HTTP body=%d bytes, elapsed=%v, cap=%d MiB/s, ordinary send=%v, old receive budget=%v, snapshot budget=%v, HTTP %d",
			r.image, r.body, r.elapsed, slowSnapshotRate>>20, sendTimeout, 60*sendTimeout, snapshotBudget, r.status)
	case <-ctx.Done():
		t.Fatal("no HTTP snapshot result: ", ctx.Err())
	}
	waitFor(t, "disk snapshot installation", func() bool { return lagging.inst.Status().SnapshotIndex == cut })
	check := func(key string, rev uint64, want []byte) {
		t.Helper()
		got := lagging.store.Peek(key, rev)
		if got.Status != store.GetHit || got.Version.Rev != rev || !bytes.Equal(got.Version.Data, want) {
			t.Fatalf("key %s revision %d: status=%v rev=%d bytes=%d", key, rev, got.Status, got.Version.Rev, len(got.Version.Data))
		}
	}
	rng.Seed(1)
	for i, rev := range revs {
		_, _ = rng.Read(data)
		check(seedKey(i), rev, data)
	}
	waitFor(t, "replica catches up past checkpoint", func() bool {
		s, l := lagging.inst.Status(), leader.inst.Status()
		return s.AppliedIndex > cut && s.AppliedIndex == l.CommitIndex
	})
	check("tail", tailRev, tail)
	if n := slow.attempts.Load(); n != 1 {
		t.Fatalf("snapshot attempts=%d, want 1", n)
	}
	t.Logf("disk snapshot index=%d, follower applied=%d, verified %d seed versions and tail rev=%d", cut, lagging.inst.Status().AppliedIndex, len(revs), tailRev)
}
