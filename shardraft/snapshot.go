package shardraft

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"time"

	"go.etcd.io/raft/v3/raftpb"
)

// The cache checkpoint stays opaque. A length-prefixed metadata envelope avoids
// base64-encoding the cache a second time and retains peer URLs after compaction.
type snapshotMetadata struct {
	Version    int
	Index      uint64
	Peers      map[uint64]Peer
	Removed    map[uint64]bool
	Operations map[string]membershipRecord
	// Image replaces the state machine payload that follows the metadata.
	Image *imageRef `json:",omitempty"`
}

func (n *Instance) confClone() raftpb.ConfState {
	conf := n.conf
	conf.Voters = slices.Clone(n.conf.Voters)
	conf.VotersOutgoing = slices.Clone(n.conf.VotersOutgoing)
	conf.Learners = slices.Clone(n.conf.Learners)
	conf.LearnersNext = slices.Clone(n.conf.LearnersNext)
	return conf
}

// registry copies the committed membership state a snapshot must carry.
func (n *Instance) registry() snapshotMetadata {
	return snapshotMetadata{Version: 1, Index: n.configIndex, Peers: maps.Clone(n.peers), Removed: maps.Clone(n.removed), Operations: maps.Clone(n.operations)}
}

type checkpointResult struct {
	image      *publishedImage
	index      uint64
	transferID uint64
	conf       raftpb.ConfState
	start      time.Time
	capture    time.Duration
	data       []byte
	err        error
}

// Reserve the same space on every peer, including after a membership change.
// Up to 128 peer records and add commands (4 KiB each), plus 1024 operations
// without peer addresses (at most 2 KiB including escaped IDs and map keys).
const membershipReserve = 4 << 20

var errSnapshotTooLarge = errors.New("checkpoint exceeds transport limit")

// snapshotBuffer accumulates the final wire envelope. Bound the allocation
// before growing, including spare capacity, even for many small writes.
type snapshotBuffer struct {
	data  []byte
	limit int
}

// Grow is an optional hint from the frozen Store. Ignore estimates beyond
// the wire budget; Write checks the actual encoded length of each fragment.
func (w *snapshotBuffer) Grow(n int) {
	if n <= cap(w.data)-len(w.data) || n > w.limit-len(w.data) {
		return
	}
	data := make([]byte, len(w.data), len(w.data)+n)
	copy(data, w.data)
	w.data = data
}

func (w *snapshotBuffer) Write(p []byte) (int, error) {
	if len(p) > w.limit-len(w.data) {
		return 0, errSnapshotTooLarge
	}
	need := len(w.data) + len(p)
	if need > cap(w.data) {
		capacity := max(need, min(w.limit/2, cap(w.data))*2)
		w.Grow(capacity - len(w.data))
	}
	w.data = append(w.data, p...)
	return len(p), nil
}

func (n *Instance) maybeCheckpoint() error {
	// A new learner rejects a snapshot from before its membership change.
	due := n.applied-n.snapshotIndex >= n.cfg.SnapshotEntries || (n.snapshotIndex > 0 && n.configIndex > n.snapshotIndex)
	if !due || n.checkpointDone != nil {
		return nil
	}

	result := checkpointResult{index: n.applied, conf: n.confClone(), start: time.Now()}
	if sm, ok := n.cache.(interface{ TransferID() uint64 }); ok {
		// Bind the decision to the captured index. The transfer may already
		// have finished by the time the background encoder reports its result.
		result.transferID = sm.TransferID()
		if n.deferredFor != 0 && n.deferredFor == result.transferID {
			return nil
		}
		n.deferredFor = 0
	}
	meta := n.registry()

	if machine, ok := n.cache.(imageStateMachine); ok {
		return n.publishImage(machine, result, meta)
	}
	var encode func(context.Context, io.Writer) error
	if machine, ok := n.cache.(checkpointCapturer); ok {
		encode = machine.CaptureCheckpoint()
	} else {
		// External implementations of the original StateMachine interface
		// promise owner-only access. Freeze their bytes before the next apply.
		data, err := n.cache.Checkpoint()
		if err != nil {
			return fmt.Errorf("checkpoint: %w", err)
		}
		data = slices.Clone(data) // an older implementation may reuse its output buffer
		encode = func(_ context.Context, w io.Writer) error { _, err := w.Write(data); return err }
	}
	return n.startCheckpoint(result, meta, encode)
}

func (n *Instance) startCheckpoint(result checkpointResult, meta snapshotMetadata, encode func(context.Context, io.Writer) error) error {
	result.capture = time.Since(result.start)
	limit := int(min(n.cfg.MaxWireBytes-wireOverhead, int64(^uint(0)>>1)))
	done := make(chan checkpointResult, 1)
	n.checkpointDone = done
	ctx := n.workerCtx
	n.workers.Add(1)
	go func() {
		defer n.workers.Done()
		result.data, result.err = encodeSnapshot(ctx, meta, encode, limit)
		done <- result // buffered so shutdown can join without draining this channel
	}()
	return nil
}

func encodeSnapshot(ctx context.Context, meta snapshotMetadata, encode func(context.Context, io.Writer) error, limit int) ([]byte, error) {
	header, err := frameSnapshotMeta(meta, limit)
	if err != nil {
		return nil, err
	}
	w := snapshotBuffer{limit: limit, data: header}
	if err := encode(ctx, &w); err != nil {
		return nil, err
	}
	return w.data, nil
}

func (n *Instance) finishCheckpoint(r checkpointResult) error {
	// Installing a remote snapshot may have superseded this local view.
	if r.index <= n.snapshotIndex {
		return nil
	}
	if r.transferID != 0 && errors.Is(r.err, errSnapshotTooLarge) {
		// Staging and the export journal are temporary. Retain the previous
		// snapshot and its entire log suffix until this transfer ends.
		n.deferredFor = r.transferID
		return nil
	}
	if r.err != nil {
		return fmt.Errorf("checkpoint at index %d: %w", r.index, r.err)
	}
	snap, err := n.storage.CreateSnapshot(r.index, &r.conf, r.data)
	if err != nil {
		return err
	}
	// Let slightly lagging followers replay entries instead of fetching the whole store.
	const retain = 500
	compact := r.index - min(r.index, retain)
	first, err := n.storage.FirstIndex()
	if err != nil {
		return err
	}
	if compact >= first {
		if err := n.storage.Compact(compact); err != nil {
			return err
		}
	}
	n.image = r.image
	size := len(r.data)
	if n.image != nil {
		n.image.term = snap.Metadata.Term
		size = 0 // The streamed image is not encoded at publication.
	}
	n.snapshotIndex = r.index
	n.lastCheckpoint = CheckpointStats{Index: r.index, Bytes: size, StartUnixNano: r.start.UnixNano(), EndUnixNano: time.Now().UnixNano(), CaptureNanos: r.capture.Nanoseconds()}
	n.observe(StageCheckpoint, r.start)
	return nil
}

// restoreSnapshot installs an accepted Ready snapshot. A placeholder installs
// the detached image staged for exactly this index, term, configuration and
// identity; anything else fails instead of installing an empty state. Storage
// then keeps a placeholder for an image this replica can serve itself.
func (n *Instance) restoreSnapshot(snap *raftpb.Snapshot) error {
	meta, payload, err := parseSnapshot(snap.Data)
	if err != nil {
		return err
	}
	machine, isImage := n.cache.(imageStateMachine)
	switch {
	case meta.Image == nil:
		n.image = nil
		if err := n.cache.Restore(payload); err != nil {
			return err
		}
	case !isImage || len(payload) != 0 || n.staged == nil || n.staged.id != meta.Image.ID || !sameSnapshot(n.staged.msg.Snapshot.Metadata, snap.Metadata):
		return fmt.Errorf("accepted snapshot has no matching detached image")
	default:
		n.image = nil
		staged := n.staged
		n.staged = nil
		if err := machine.RestoreImage(staged.image); err != nil {
			return err
		}
		id, err := transferID()
		if err != nil {
			return err
		}
		meta.Image = &imageRef{ID: id}
		data, err := frameSnapshotMeta(meta, int(min(n.cfg.MaxWireBytes-wireOverhead, int64(^uint(0)>>1))))
		if err != nil {
			return err
		}
		snap.Data = data
		n.image = &publishedImage{id: id, index: snap.Metadata.Index, term: snap.Metadata.Term, conf: snap.Metadata.ConfState, image: machine.CaptureImage()}
	}
	// Committed registry replaces seed hints. Existing send queues may remain
	// idle, but cannot grant membership or accept a removed peer's messages.
	n.peers = make(map[uint64]Peer, len(meta.Peers))
	for _, peer := range meta.Peers {
		if err := n.installPeer(peer); err != nil {
			return err
		}
	}
	n.removed, n.operations, n.configIndex = meta.Removed, meta.Operations, meta.Index
	return nil
}
