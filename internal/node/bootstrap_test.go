package node

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/internal/warmup"
)

func TestBootstrapChecksImageSizeBeforeClaimingMarker(t *testing.T) {
	m := plainMachine(t)
	for range 3 {
		if _, err := m.s.Put(strings.Repeat("k", 1024), []byte("value"), nil); err != nil {
			t.Fatal(err)
		}
	}
	data, err := m.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	n := &Node{machine: m, cfg: Config{
		BootstrapSnapshot: filepath.Join(t.TempDir(), "seed"),
		MaxRaftWireBytes:  warmup.SnapshotEnvelopeReserve + int64(len(data)) - 1,
	}}
	if err := n.claimBootstrap(); err == nil || !strings.Contains(err.Error(), "Raft wire budget") {
		t.Fatalf("oversized image: %v", err)
	}
	n.cfg.MaxRaftWireBytes++ // only the inline checkpoint fits
	if err := n.claimBootstrap(); err != nil {
		t.Fatalf("retry after increasing budget: %v", err)
	}
}

func TestBootstrapExpirationChecksRewrittenSnapshotBudget(t *testing.T) {
	s, err := store.New(store.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put("seed", []byte("value"), nil); err != nil {
		t.Fatal(err)
	}
	data, err := s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	size := int64(len(data))
	n := &Node{cfg: Config{TTL: time.Minute}, store: s}
	if err := n.initializeBootstrapExpiration(size, size+5); err == nil || !strings.Contains(err.Error(), "Raft wire budget") {
		t.Fatalf("snapshot limit after initializing TTL: %v", err)
	}
	if err := s.Restore(data); err != nil {
		t.Fatal(err)
	}
	if err := n.initializeBootstrapExpiration(size, size+25); err != nil {
		t.Fatalf("snapshot with room for its deadline: %v", err)
	}
}
