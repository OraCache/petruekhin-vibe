package shardraft

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"

	"go.etcd.io/raft/v3/raftpb"
)

// One JSON header, one JSON record per unapplied entry, raw FSM bytes, SHA-256.
type restartHeader struct {
	Version                        int
	Region, Group, WireGroup, Node string
	Shard                          uint32
	Peer, Sequence, Last           uint64
	Hard                           raftpb.HardState
	Applied                        raftpb.SnapshotMetadata
	Registry                       snapshotMetadata
}

// SaveRestart publishes a one-shot image after Run has returned successfully.
func (n *Instance) SaveRestart() error {
	path := n.cfg.RestartPath
	if path == "" {
		return nil
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.lifecycle != 2 || n.workerCtx == nil || n.Status().LastError != "" || n.recovering {
		return errors.New("restart requires a successful stopped Run")
	}
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, ".restart-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	w := bufio.NewWriterSize(f, 128<<10)
	err = n.writeRestart(w)
	if err == nil {
		err = w.Flush()
	}
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = os.Rename(f.Name(), path); err != nil {
		return err
	}
	// Never make bootstrap possible between removing the marker and publishing.
	if err = syncRestartDir(path); err != nil {
		return err
	}
	if err = os.Remove(path + ".consumed"); err != nil {
		return err
	}
	n.lifecycle = 3
	return syncRestartDir(path)
}

func syncRestartDir(path string) error {
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

type restartPayload struct {
	io.Writer
	size int64
}

func (w *restartPayload) Write(p []byte) (int, error) {
	n, err := w.Writer.Write(p)
	w.size += int64(n)
	return n, err
}

func (n *Instance) writeRestart(w io.Writer) error {
	term, err := n.storage.Term(n.applied)
	if err != nil {
		return err
	}
	h := restartHeader{
		Version: 1, Region: n.cfg.RegionID, Shard: n.cfg.ShardID, Group: n.cfg.GroupID,
		WireGroup: n.wireGroup, Peer: n.cfg.PeerID, Node: n.peers[n.cfg.PeerID].NodeID,
		Sequence: n.sequence, Last: n.lastIndex, Hard: n.raw.BasicStatus().HardState,
		Applied:  raftpb.SnapshotMetadata{Index: n.applied, Term: term, ConfState: n.conf},
		Registry: n.registry(),
	}
	var image SnapshotImage
	if sm, ok := n.cache.(imageStateMachine); ok {
		id, err := transferID()
		if err != nil {
			return err
		}
		h.Registry.Image = &imageRef{ID: id}
		image = sm.CaptureImage()
	}
	data, err := frameSnapshotMeta(h.Registry, membershipReserve)
	if err != nil {
		return err
	}
	if image != nil {
		if err = n.checkSendable(data, image); err != nil {
			return err
		}
	}
	sum := sha256.New()
	body := io.MultiWriter(w, sum)
	enc := json.NewEncoder(body)
	if err := enc.Encode(h); err != nil {
		return err
	}
	if n.lastIndex > n.applied {
		entries, err := n.storage.Entries(n.applied+1, n.lastIndex+1, math.MaxUint64)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if err := enc.Encode(entry); err != nil {
				return err
			}
		}
	}
	payload := &restartPayload{Writer: body}
	if image != nil {
		err = image.WriteImage(context.Background(), payload)
	} else if sm, ok := n.cache.(checkpointCapturer); ok {
		err = sm.CaptureCheckpoint()(context.Background(), payload)
	} else {
		var data []byte
		data, err = n.cache.Checkpoint()
		if err == nil {
			_, err = payload.Write(data)
		}
	}
	if err != nil {
		return err
	}
	if image != nil {
		size, err := image.Size()
		if err != nil {
			return err
		}
		if payload.size != size {
			return fmt.Errorf("restart image wrote %d bytes, expected %d", payload.size, size)
		}
	} else if payload.size > n.cfg.MaxWireBytes-wireOverhead-int64(len(data)) {
		return errSnapshotTooLarge
	}
	_, err = w.Write(sum.Sum(nil))
	return err
}

func (n *Instance) loadRestart() error {
	path := n.cfg.RestartPath
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	marker := path + ".consumed"
	// Claim before reading so concurrent constructors cannot restore different generations.
	m, err := os.OpenFile(marker, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return fmt.Errorf("restart requires a clean shutdown: %w", err)
	}
	if err = m.Close(); err != nil {
		return err
	}
	if err = syncRestartDir(path); err != nil {
		return err
	}
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	} // Fence even the first run.
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("restart must be a regular file")
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	if err = n.readRestart(f, info.Size()); err != nil {
		// A rejected image is still intact and can be retried with the correct configuration.
		return errors.Join(err, os.Remove(marker))
	}
	if err = os.Remove(path); err != nil {
		return err
	}
	return syncRestartDir(path)
}

func (n *Instance) readRestart(f *os.File, size int64) error {
	size -= sha256.Size
	if size <= 0 {
		return io.ErrUnexpectedEOF
	}
	sum := sha256.New()
	if _, err := io.CopyN(sum, f, size); err != nil {
		return err
	}
	var want [sha256.Size]byte
	if _, err := io.ReadFull(f, want[:]); err != nil {
		return err
	}
	if !bytes.Equal(sum.Sum(nil), want[:]) {
		return errors.New("restart checksum mismatch")
	}
	dec := json.NewDecoder(io.NewSectionReader(f, 0, size))
	var h restartHeader
	if err := dec.Decode(&h); err != nil {
		return err
	}
	if h.Version != 1 || h.Region != n.cfg.RegionID || h.Group != n.cfg.GroupID || h.WireGroup != n.wireGroup ||
		h.Shard != n.cfg.ShardID || h.Peer != n.cfg.PeerID || h.Node != n.peers[h.Peer].NodeID {
		return errors.New("restart identity mismatch")
	}
	a := h.Applied
	if a.Index > h.Hard.Commit || h.Hard.Commit > h.Last || a.Term > h.Hard.Term ||
		h.Registry.Index > a.Index || a.Index == 0 && !n.cfg.Join {
		return errors.New("invalid restart indices")
	}
	var entries []raftpb.Entry
	term := a.Term
	for i := a.Index; i < h.Last; i++ {
		var e raftpb.Entry
		if err := dec.Decode(&e); err != nil {
			return err
		}
		if e.Index != i+1 || e.Term < term || e.Term > h.Hard.Term {
			return errors.New("invalid restart log")
		}
		term = e.Term
		entries = append(entries, e)
	}
	offset := dec.InputOffset() + 1 // Encoder terminates each record with a newline.
	length := size - offset
	if length < 0 || length > n.cfg.MaxWireBytes {
		return errSnapshotTooLarge
	}
	payload := io.NewSectionReader(f, offset, length)
	data, err := frameSnapshotMeta(h.Registry, membershipReserve)
	if err != nil {
		return err
	}
	snap := raftpb.Snapshot{Metadata: a, Data: data}
	if ref := h.Registry.Image; ref != nil {
		sm, ok := n.cache.(imageStateMachine)
		if !ok {
			return errors.New("restart needs streaming FSM")
		}
		image, err := sm.ReadImage(context.Background(), payload, length)
		if err != nil {
			return err
		}
		if pos, err := payload.Seek(0, io.SeekCurrent); err != nil || pos != length {
			return errors.New("restart image not fully read")
		}
		if err = n.checkSendable(data, image); err != nil {
			return err
		}
		n.staged = &stagedSnapshot{id: ref.ID, image: image, msg: raftpb.Message{Snapshot: &snap}}
	} else {
		if length+int64(len(data)) > n.cfg.MaxWireBytes-wireOverhead {
			return errSnapshotTooLarge
		}
		b := bytes.NewBuffer(data)
		if _, err = io.CopyN(b, payload, length); err != nil {
			return err
		}
		snap.Data = b.Bytes()
	}
	// Preallocate learned queues so installPeer leaves sender startup to Run.
	for id, p := range h.Registry.Peers {
		if id == 0 || id != p.ID {
			return errors.New("invalid restart peer")
		}
		if id != h.Peer && n.outbound[id] == nil {
			n.outbound[id] = make(chan outgoing, peerQueue)
		}
	}
	if err = n.restoreSnapshot(&snap); err != nil {
		return err
	}
	if a.Index != 0 {
		if err = n.storage.ApplySnapshot(snap); err != nil {
			return err
		}
	}
	if err = n.storage.Append(entries); err != nil {
		return err
	}
	n.applied, n.snapshotIndex, n.lastIndex, n.conf, n.sequence = a.Index, a.Index, h.Last, a.ConfState, h.Sequence
	return n.storage.SetHardState(h.Hard)
}
