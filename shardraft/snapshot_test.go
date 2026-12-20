package shardraft

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"testing"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

type snapshotTestMachine struct {
	StateMachine
	encode func(context.Context, io.Writer) error
}

func (m snapshotTestMachine) CaptureCheckpoint() func(context.Context, io.Writer) error {
	return m.encode
}

func TestCheckpointRetainsLogTail(t *testing.T) {
	for _, stream := range []bool{false, true} {
		n := Instance{storage: raft.NewMemoryStorage(), workerCtx: t.Context(),
			cfg:   Config{MaxWireBytes: DefaultMaxWireBytes, SnapshotEntries: 1},
			cache: snapshotTestMachine{encode: func(context.Context, io.Writer) error { return nil }}}
		if stream {
			n.cache = &fakeMachine{}
		}
		entries := make([]raftpb.Entry, 501)
		for i := range entries {
			entries[i] = raftpb.Entry{Index: uint64(i + 1), Term: 1}
		}
		if err := n.storage.Append(entries); err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct{ index, first uint64 }{{500, 1}, {501, 2}} {
			n.applied = tc.index
			if err := n.maybeCheckpoint(); err != nil {
				t.Fatal(err)
			}
			if n.checkpointDone != nil {
				if err := n.finishCheckpoint(<-n.checkpointDone); err != nil {
					t.Fatal(err)
				}
				n.checkpointDone = nil
			}

			first, _ := n.storage.FirstIndex()
			snap, _ := n.storage.Snapshot()
			if (n.image != nil) != stream || first != tc.first || snap.Metadata.Index != tc.index {
				t.Fatalf("stream=%v checkpoint %d: first=%d snapshot=%d", stream, tc.index, first, snap.Metadata.Index)
			}
		}
	}
}

type warmImageMachine struct {
	*fakeMachine
	blocked bool
}

func (m *warmImageMachine) CheckpointBlocked() bool { return m.blocked }

func TestBootstrapImageWaitsForWarmupAndCarriesIdempotency(t *testing.T) {
	machine := &warmImageMachine{&fakeMachine{}, true}
	n := Instance{storage: raft.NewMemoryStorage(), cache: machine, applied: 1, configIndex: 1,
		cfg:   Config{MaxWireBytes: DefaultMaxWireBytes, SnapshotEntries: 1000, SnapshotOnBootstrap: true, IdempotencyPolicy: "policy"},
		peers: map[uint64]Peer{}, removed: map[uint64]bool{}, operations: map[string]membershipRecord{}, idempotencyEnabled: true, idempotencyClock: 7}
	if err := n.storage.Append([]raftpb.Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}}); err != nil {
		t.Fatal(err)
	}
	if err := n.maybeCheckpoint(); err != nil || n.image != nil {
		t.Fatalf("blocked bootstrap: %v", err)
	}
	machine.blocked = false
	if err := n.maybeCheckpoint(); err != nil {
		t.Fatal(err)
	}
	snap, _ := n.storage.Snapshot()
	if first, _ := n.storage.FirstIndex(); first != 2 || snap.Metadata.Index != 1 {
		t.Fatalf("bootstrap first=%d snapshot=%d", first, snap.Metadata.Index)
	}
	meta, _, err := parseSnapshot(snap.Data)
	if err != nil || meta.Image == nil || meta.Version != 2 || meta.IdempotencyPolicy != "policy" || meta.IdempotencyClock != 7 {
		t.Fatalf("metadata: %+v %v", meta, err)
	}
	n.staged = &stagedSnapshot{msg: raftpb.Message{Snapshot: &snap}, id: meta.Image.ID, image: n.image.image}
	n.cfg.IdempotencyPolicy = "other"
	if err := n.restoreSnapshot(&snap); err == nil || machine.installs() != 0 {
		t.Fatal("installed incompatible policy")
	}
	n.cfg.IdempotencyPolicy = "policy"
	n.idempotencyEnabled, n.idempotencyClock = false, 0
	if err := n.restoreSnapshot(&snap); err != nil || !n.idempotencyEnabled || n.idempotencyClock != 7 {
		t.Fatalf("restore: %v clock=%d", err, n.idempotencyClock)
	}
}

func TestRegisterCapturedIndexAndCompactOnlyAfterSuccess(t *testing.T) {
	for _, mode := range []string{"success", "encode-error", "wire-limit"} {
		t.Run(mode, func(t *testing.T) {
			gate := make(chan struct{})
			defer func() { // release a worker even on an early assertion failure
				select {
				case <-gate:
				default:
					close(gate)
				}
			}()
			m := snapshotTestMachine{encode: func(_ context.Context, w io.Writer) error {
				<-gate
				if mode == "encode-error" {
					return errors.New("injected encoder error")
				}
				size := 10
				if mode == "wire-limit" {
					size = 4096
				}
				_, err := w.Write(make([]byte, size))
				return err
			}}
			n := Instance{storage: raft.NewMemoryStorage(), cache: m, workerCtx: context.Background(),
				peers: map[uint64]Peer{1: {ID: 1, NodeID: "original"}}, removed: map[uint64]bool{}, operations: map[string]membershipRecord{},
				conf: raftpb.ConfState{Voters: []uint64{1}}, configIndex: 1, applied: 2,
				cfg: Config{SnapshotEntries: 2, MaxWireBytes: wireOverhead + 1024}}
			if err := n.storage.Append([]raftpb.Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}, {Index: 3, Term: 2}}); err != nil {
				t.Fatal(err)
			}
			if err := n.maybeCheckpoint(); err != nil {
				t.Fatal(err)
			}
			n.applied = 3
			n.conf.Voters[0] = 2
			n.configIndex = 3
			delete(n.peers, 1)
			n.removed[1] = true
			n.operations["later"] = membershipRecord{Index: 3}
			close(gate)
			result := <-n.checkpointDone
			n.workers.Wait()
			err := n.finishCheckpoint(result)
			snap, _ := n.storage.Snapshot()
			first, _ := n.storage.FirstIndex()
			if mode != "success" {
				if err == nil || n.snapshotIndex != 0 || snap.Metadata.Index != 0 || first != 1 {
					t.Fatalf("failed checkpoint changed storage: err=%v first=%d snapshot=%d", err, first, snap.Metadata.Index)
				}
				return
			}
			if err != nil || n.applied != 3 || n.snapshotIndex != 2 || first != 1 || snap.Metadata.Index != 2 || snap.Metadata.Term != 1 || !slices.Equal(snap.Metadata.ConfState.Voters, []uint64{1}) {
				t.Fatalf("wrong snapshot: %v %+v first=%d", err, snap.Metadata, first)
			}
			var meta snapshotMetadata
			end := 4 + binary.BigEndian.Uint32(snap.Data)
			if err := json.Unmarshal(snap.Data[4:end], &meta); err != nil {
				t.Fatal(err)
			}
			if meta.Index != 1 || meta.Peers[1].NodeID != "original" || len(meta.Removed) != 0 || len(meta.Operations) != 0 {
				t.Fatalf("wrong registry: %+v", meta)
			}
		})
	}
}
