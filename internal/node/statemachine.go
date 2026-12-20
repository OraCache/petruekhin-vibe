package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"sync"
	"sync/atomic"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	rpb "github.com/OraCache/oracache/gen/replication/v1"
	"github.com/OraCache/oracache/internal/replication"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/internal/ttl"
	"github.com/OraCache/oracache/shardraft"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// StateMachine adapts the versioned LRU store to shardraft.StateMachine.
//
// Get reads without directly changing LRU. Successful reads are buffered
// and applied through the master's Raft log to update LRU and expiration.
//
// Revisions are the store's global sequence: strictly increasing and never
// reused, but not dense per key. expected_rev follows the protobuf contract
// (0 means "key must not exist").
type StateMachine struct {
	s                  *store.Store
	replication        *replication.State
	imageIdentity      *replication.State // immutable validation base for transport goroutines
	outboxPending      map[string]*atomic.Uint64
	readPaused         map[string]*atomic.Bool
	readChanged        chan struct{}
	snapshotMu         sync.RWMutex
	snapshots          map[string]preparedSnapshot
	importing          *snapshotImport
	snapshotLimit      uint64
	reads              *ttl.Buffer
	idempotency        map[string]idempotencyRecord
	idempotencyBytes   int64
	idempotencyMetrics *prometheus.CounterVec
}

var _ shardraft.StateMachine = (*StateMachine)(nil)

// NewStateMachine wraps s. The store must be private to the Raft instance.
func NewStateMachine(s *store.Store, replication *replication.State) *StateMachine {
	pending := make(map[string]*atomic.Uint64)
	paused := make(map[string]*atomic.Bool)
	for _, target := range replication.Config().TargetRegions {
		pending[target] = new(atomic.Uint64)
		pending[target].Store(replication.Pending(target))
		paused[target] = new(atomic.Bool)
		paused[target].Store(replication.ReadPaused(target))
	}
	return &StateMachine{s: s, replication: replication, imageIdentity: replication.Empty(),
		outboxPending: pending, readPaused: paused,
		readChanged: make(chan struct{}, 1),
		snapshots:   make(map[string]preparedSnapshot), snapshotLimit: uint64(shardraft.DefaultMaxWireBytes),
		reads: ttl.NewBuffer(ttl.DefaultBufferCapacity)}
}

func (m *StateMachine) Get(_ context.Context, r *pb.GetRequest, _ ...grpc.CallOption) (*pb.GetResponse, error) {
	return m.get(r, m.s.Peek)
}

// GetBorrowed returns immutable arena data for the node's gRPC encoder only.
func (m *StateMachine) GetBorrowed(_ context.Context, r *pb.GetRequest) (*pb.GetResponse, error) {
	return m.get(r, m.s.PeekBorrowed)
}

func (m *StateMachine) get(r *pb.GetRequest, peek func(string, uint64) store.GetResult) (*pb.GetResponse, error) {
	if m.importing != nil {
		return nil, status.Error(codes.Unavailable, "replica is installing a replication snapshot")
	}
	if r.GetKey() == "" {
		return nil, errEmptyKey
	}
	res := peek(r.Key, r.Rev)
	switch res.Status {
	case store.GetHit:
		m.reads.Record(r.Key, res.Version.Rev)
		return &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_HIT, Rev: res.Version.Rev, Data: res.Version.Data, LatestRev: res.LatestRev}, nil
	case store.GetVersionNotFound:
		return &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_VERSION_NOT_FOUND, LatestRev: res.LatestRev}, nil
	default:
		return &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_MISS}, nil
	}
}

func (m *StateMachine) Put(_ context.Context, r *pb.PutRequest, _ ...grpc.CallOption) (*pb.PutResponse, error) {
	return m.put(r, 0)
}

func (m *StateMachine) put(r *pb.PutRequest, expiresAt int64) (*pb.PutResponse, error) {
	if r.GetKey() == "" {
		return nil, errEmptyKey
	}
	// Store itself retains even an oversized last entry. The Raft adapter must
	// bound keys too, otherwise a single escaped key could exceed snapshot size.
	if int64(len(r.Key))+int64(len(r.Data))+96 > m.s.Config().MaxBytes {
		return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_TOO_LARGE}, nil
	}
	if err := m.replication.CanWrite(); err != nil {
		return nil, err
	}
	var admit func([]string, []uint64, uint64) error
	if len(m.outboxPending) != 0 {
		admit = func(evicted []string, trimmed []uint64, rev uint64) error {
			return m.replication.EnqueuePut(r.Key, rev, r.Data, evicted, trimmed)
		}
	}
	var res store.PutResult
	var err error
	if expiresAt > 0 {
		res, err = m.s.PutWithExpirationAndAdmission(
			r.Key, r.Data, r.ExpectedRev, expiresAt, admit,
		)
	} else {
		res, err = m.s.PutWithAdmission(
			r.Key, r.Data, r.ExpectedRev, admit,
		)
	}
	if err != nil {
		if errors.Is(err, store.ErrRevisionsExhausted) {
			return nil, status.Error(codes.ResourceExhausted, err.Error())
		}
		return nil, err
	}
	switch res.Status {
	case store.PutOK:
		m.updateOutboxMetrics()
		return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_OK, Rev: res.Rev}, nil
	case store.PutConflict:
		return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_CONFLICT, Rev: res.Rev}, nil
	default:
		return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_TOO_LARGE}, nil
	}
}

func (m *StateMachine) putTooLarge(r *pb.PutRequest) bool {
	cfg := m.s.Config()
	return len(r.Data) > cfg.MaxValueBytes || int64(len(r.Key))+int64(len(r.Data))+96 > cfg.MaxBytes
}

func (m *StateMachine) Delete(_ context.Context, r *pb.DeleteRequest, _ ...grpc.CallOption) (*pb.DeleteResponse, error) {
	if r.GetKey() == "" {
		return nil, errEmptyKey
	}
	if err := m.replication.CanWrite(); err != nil {
		return nil, err
	}
	if m.s.Delete(r.Key, r.Rev) {
		m.replication.Enqueue(r.Key, rpb.Mutation_MUTATION_DELETE, r.Rev, nil)
		m.updateOutboxMetrics()
		return &pb.DeleteResponse{Status: pb.DeleteStatus_DELETE_STATUS_DELETED}, nil
	}
	return &pb.DeleteResponse{Status: pb.DeleteStatus_DELETE_STATUS_NOT_FOUND}, nil
}

type stateCheckpoint struct {
	Format      int
	Store       json.RawMessage
	Replication json.RawMessage              `json:",omitempty"`
	Idempotency map[string]idempotencyRecord `json:",omitempty"`
	Import      *snapshotImport

	// Prepared before installing either kind of Store checkpoint.
	restored         *replication.State
	idempotencyBytes int64
}

// CaptureCheckpoint freezes the store, outbox and replay results at the same
// committed index. The Raft worker serializes the frozen state off the owner loop.
func (m *StateMachine) CaptureCheckpoint() func(context.Context, io.Writer) error {
	return m.captureCheckpoint(m.s.CaptureCheckpoint())
}

// A nil Store encoder captures only the metadata that precedes an arena image.
func (m *StateMachine) captureCheckpoint(encodeStore func(context.Context, io.Writer) error) func(context.Context, io.Writer) error {
	hasReplication := m.replication.Configured()
	if !hasReplication && len(m.idempotency) == 0 {
		return encodeStore
	}
	var replica *replication.State
	if hasReplication {
		replica = m.replication.Frozen()
	}
	// Response bytes are immutable after apply. Only the map can change.
	records := maps.Clone(m.idempotency)
	header := `{"Format":2`
	if len(records) != 0 {
		header = `{"Format":3`
	}
	if encodeStore != nil {
		header += `,"Store":`
	}
	var importing *snapshotImport
	if m.importing != nil {
		frozen := *m.importing
		frozen.Data = frozen.Data[:len(frozen.Data):len(frozen.Data)]
		importing = &frozen
	}
	return func(ctx context.Context, w io.Writer) error {
		if _, err := io.WriteString(w, header); err != nil {
			return err
		}
		if encodeStore != nil {
			if err := encodeStore(ctx, w); err != nil {
				return err
			}
		}
		if replica != nil {
			data, err := replica.Checkpoint()
			if err != nil {
				return err
			}
			if _, err := io.WriteString(w, `,"Replication":`); err != nil {
				return err
			}
			if _, err := w.Write(data); err != nil {
				return err
			}
		}
		if len(records) != 0 {
			data, err := json.Marshal(records)
			if err != nil {
				return err
			}
			if _, err := io.WriteString(w, `,"Idempotency":`); err != nil {
				return err
			}
			if _, err := w.Write(data); err != nil {
				return err
			}
		}
		if importing != nil {
			if _, err := io.WriteString(w, `,"Import":`); err != nil {
				return err
			}
			if err := json.NewEncoder(w).Encode(importing); err != nil {
				return err
			}
		}
		_, err := io.WriteString(w, "}")
		return err
	}
}

func (m *StateMachine) Checkpoint() ([]byte, error) {
	var buf bytes.Buffer
	err := m.CaptureCheckpoint()(context.Background(), &buf)
	return buf.Bytes(), err
}

func (m *StateMachine) Restore(data []byte) error {
	if bytes.HasPrefix(data, []byte(stateImageMagic)) {
		return m.restoreInline(data)
	}
	var c stateCheckpoint
	if err := json.Unmarshal(data, &c); err != nil {
		return err
	}
	if len(c.Store) == 0 && (c.Format == 1 || c.Format == 2) {
		// Store checkpoints are bare; only V1 was supported for a legacy
		// upgrade into a replication-configured group.
		if !m.replication.Configured() || c.Format == 1 {
			c.Store = data
		}
	} else if c.Format == 1 {
		return fmt.Errorf("node: unsupported replication checkpoint format %d", c.Format)
	}
	if len(c.Store) == 0 || c.Format < 1 || c.Format > 3 {
		return fmt.Errorf("node: invalid checkpoint format %d", c.Format)
	}
	if err := c.prepare(m.replication, m.snapshotLimit); err != nil {
		return err
	}
	var err error
	if c.restored.Config().SourceRegion != "" {
		err = m.s.RestoreReplica(c.Store)
	} else {
		err = m.s.Restore(c.Store)
	}
	if err != nil {
		return err
	}
	m.installMetadata(&c)
	return nil
}

func (c *stateCheckpoint) prepare(base *replication.State, snapshotLimit uint64) error {
	restored := base
	if len(c.Replication) != 0 {
		var err error
		restored, err = base.Restored(c.Replication)
		if err != nil {
			return err
		}
	} else if c.Format != 1 && base.Configured() {
		return errors.New("node: missing replication checkpoint")
	} else if c.Format == 1 && base.Configured() {
		restored = base.Empty()
	}
	var bytes int64
	for id, record := range c.Idempotency {
		if len(id) != 64 || record.Expires == 0 || len(record.Response) == 0 || len(record.Response) > 15*1000 {
			return errors.New("node: invalid idempotency checkpoint record")
		}
		bytes += recordCost(len(record.Response))
	}
	if c.Import != nil {
		point := &rpb.ResyncPoint{Generation: c.Import.Generation, Position: c.Import.Position}
		if restored.Config().SourceRegion == "" || uint64(len(c.Import.Data)) > snapshotLimit || restored.CheckSnapshotPoint(point) != nil {
			return fmt.Errorf("node: invalid in-progress replication snapshot")
		}
	}
	c.restored, c.idempotencyBytes = restored, bytes
	return nil
}

func (m *StateMachine) installMetadata(c *stateCheckpoint) {
	m.idempotency, m.idempotencyBytes = c.Idempotency, c.idempotencyBytes
	m.replication = c.restored
	m.importing = c.Import
	m.snapshotMu.Lock()
	clear(m.snapshots)
	m.snapshotMu.Unlock()
	m.updateOutboxMetrics()
}

var errEmptyKey = status.Error(codes.InvalidArgument, "key must not be empty")
