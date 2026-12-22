package shardraft

import (
	"context"
	"io"
	"os"
	"testing"
	"time"

	"github.com/OraCache/oracache/internal/cache"
	"go.etcd.io/raft/v3/raftpb"
)

func stepRestart(t *testing.T, n *Instance, m raftpb.Message) {
	t.Helper()
	b, err := m.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if err = n.Step(t.Context(), n.wireGroup, b); err != nil {
		t.Fatal(err)
	}
}

func TestRestartKeepsVoteAndUncommittedTail(t *testing.T) {
	path := t.TempDir() + "/restart"
	r := newReceiver(t, func(c *Config) { c.RestartPath = path; c.TickInterval = time.Hour })
	vote := raftpb.Message{Type: raftpb.MsgVote, From: 1, To: 3, Term: 7, Index: 3, LogTerm: 1}
	stepRestart(t, r.n, vote)
	stepRestart(t, r.n, raftpb.Message{Type: raftpb.MsgApp, From: 1, To: 3, Term: 7, Index: 3, LogTerm: 1, Commit: 3, Entries: []raftpb.Entry{{Term: 7, Index: 4}}})
	eventually(t, "uncommitted append", func() bool { return r.n.Status().LastIndex == 4 })
	r.stop(t)
	if err := r.n.SaveRestart(); err != nil {
		t.Fatal(err)
	}
	m := &fakeMachine{StateMachine: AdaptCache(cache.New())}
	n, err := NewInstance(r.cfg, m, NewMemoryNetwork())
	if err != nil {
		t.Fatal(err)
	}
	if s := n.Status(); s.Term != 7 || s.CommitIndex != 3 || s.AppliedIndex != 3 || s.LastIndex != 4 || !s.Member || m.installs() != 1 {
		t.Fatalf("restored %+v installs=%d", s, m.installs())
	}
	if _, err := NewInstance(r.cfg, m, NewMemoryNetwork()); err == nil {
		t.Fatal("reused consumed image")
	}
	done := make(chan error, 1)
	go func() { done <- n.Run(context.Background()) }()
	defer n.Close()
	eventually(t, "running", func() bool { return n.Status().Running })
	vote.From, vote.Index, vote.LogTerm = 2, 4, 7
	stepRestart(t, n, vote)
	stepRestart(t, n, raftpb.Message{Type: raftpb.MsgApp, From: 1, To: 3, Term: 7, Index: 4, LogTerm: 7, Commit: 4})
	eventually(t, "tail committed", func() bool { return n.Status().AppliedIndex == 4 })
	n.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := n.raw.BasicStatus().Vote; got != 1 {
		t.Fatalf("voted twice: %d", got)
	}
	if err := n.SaveRestart(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatal(err)
	}
}

type shortImage struct{ fakeImage }

func (shortImage) WriteImage(context.Context, io.Writer) error { return nil }

type shortMachine struct{ *fakeMachine }

func (shortMachine) CaptureImage() SnapshotImage { return shortImage{fakeImage{[]byte("GOOD")}} }

func TestRestartFailedSaveLeavesFence(t *testing.T) {
	path := t.TempDir() + "/restart"
	r := newReceiver(t, func(c *Config) { c.RestartPath = path })
	if err := r.n.SaveRestart(); err == nil {
		t.Fatal("saved running peer")
	}
	r.stop(t)
	if _, err := NewInstance(r.cfg, r.m, NewMemoryNetwork()); err == nil {
		t.Fatal("bootstrapped after first run without save")
	}
	r.n.cache = shortMachine{r.m}
	if err := r.n.SaveRestart(); err == nil {
		t.Fatal("published incomplete image")
	}
	if _, err := NewInstance(r.cfg, r.m, NewMemoryNetwork()); err == nil {
		t.Fatal("bootstrapped after failed save")
	}
}

func TestRestartRejectsWrongIdentityAndDamage(t *testing.T) {
	path := t.TempDir() + "/restart"
	r := newReceiver(t, func(c *Config) { c.RestartPath = path })
	r.stop(t)
	if err := r.n.SaveRestart(); err != nil {
		t.Fatal(err)
	}
	reject := func(c Config, m StateMachine) {
		t.Helper()
		if _, err := NewInstance(c, m, NewMemoryNetwork()); err == nil {
			t.Fatal("invalid restart accepted")
		}
	}
	c := r.cfg
	c.PeerID = 1
	reject(c, r.m)
	c = r.cfg
	c.ShardID++
	reject(c, r.m)
	c = r.cfg
	c.Peers = append([]Peer(nil), c.Peers...)
	c.Peers[2].NodeID = "other"
	reject(c, r.m)
	reject(r.cfg, configuredImageMachine{r.m})
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-33] ^= 1
	if err = os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	reject(r.cfg, r.m)
	if r.m.installs() != 0 {
		t.Fatal("invalid image reached FSM")
	}
}
