package store

import (
	"errors"
	"fmt"
	"math"
	"sync"

	"github.com/google/btree"
)

const (
	DefaultMaxVersions   = 3
	DefaultMaxBytes      = 1280 << 20
	DefaultMaxValueBytes = 10 << 10
)

const (
	keyOverhead     = 64
	versionOverhead = 32
)

var ErrRevisionsExhausted = errors.New("store: revision sequence exhausted")

type Config struct {
	MaxVersions   int
	MaxBytes      int64
	MaxValueBytes int
}

func (c Config) withDefaults() Config {
	if c.MaxVersions == 0 {
		c.MaxVersions = DefaultMaxVersions
	}
	if c.MaxBytes == 0 {
		c.MaxBytes = DefaultMaxBytes
	}
	if c.MaxValueBytes == 0 {
		c.MaxValueBytes = DefaultMaxValueBytes
	}
	return c
}

func (c Config) validate() error {
	switch {
	case c.MaxVersions < 1:
		return fmt.Errorf("store: MaxVersions must be >= 1, got %d", c.MaxVersions)
	case c.MaxValueBytes < 1:
		return fmt.Errorf("store: MaxValueBytes must be >= 1, got %d", c.MaxValueBytes)
	case c.MaxBytes < keyOverhead+versionOverhead ||
		c.MaxBytes-(keyOverhead+versionOverhead) < int64(c.MaxValueBytes):
		return fmt.Errorf("store: MaxBytes %d is too small for a %d-byte value", c.MaxBytes, c.MaxValueBytes)
	}
	return nil
}

func (c Config) fitsRecord(key string, data []byte) bool {
	return len(data) <= c.MaxValueBytes && int64(len(key))+int64(len(data))+recordHeader <= maxRecord
}

type Version struct {
	Rev  uint64
	Data []byte
}

type GetStatus int

const (
	GetMiss GetStatus = iota
	GetHit
	GetVersionNotFound
)

type GetResult struct {
	Status    GetStatus
	Version   Version
	LatestRev uint64
}

type PutStatus int

const (
	PutOK PutStatus = iota
	PutConflict
	PutTooLarge
)

type PutResult struct {
	Status PutStatus
	Rev    uint64
}

type Stats struct {
	Keys  int
	Bytes int64
}

// entry is the mutable per-key record behind the map. versions is never edited
// in place: every change installs a new slice, so a slice that was once shared
// with a frozen view stays valid.
type entry struct {
	key          string
	versions     []stored
	size         int64
	rec          uint64 // recency, the entry's position in state.order
	expiresAt    int64  // shared Unix millisecond deadline, zero if unset
	older, newer *entry
	priority     uint64
	minDeadline  int64
}

// recency is an immutable item of the recency tree. Its position is the
// explicit counter assigned when the key was last written or read with
// promotion, not the revision of its latest surviving version: deleting a
// version leaves the position alone.
type recency struct {
	rec       uint64
	key       string
	expiresAt int64
}

func lessRecency(a, b recency) bool { return a.rec < b.rec }

const treeDegree = 32

func (e *entry) latest() uint64 { return e.versions[len(e.versions)-1].Rev }

func (e *entry) computeSize() int64 {
	size := int64(keyOverhead + len(e.key))
	for _, v := range e.versions {
		size += int64(versionOverhead + v.dataLen())
	}
	return size
}

// state is everything a restore replaces. It can be built detached from a Store.
//
// order is a copy-on-write tree: the most recently used key has the largest
// recency and the eviction victim the smallest. clock is the last recency
// assigned. orderBytes is the sum of 4+len(key) over the keys, kept
// incrementally for the image header.
type state struct {
	entries    map[string]*entry
	order      *btree.BTreeG[recency]
	clock      uint64
	deadlines  *entry
	used       int64
	orderBytes int64
	arena      arena
}

func newState(cfg Config) state {
	return state{
		entries: make(map[string]*entry),
		order:   btree.NewG(treeDegree, lessRecency),
		arena:   newArena(segmentSizeFor(cfg)),
	}
}

// Both indexes use the same recency. Only the image tree needs immutable items.
func (st *state) link(e *entry) {
	st.clock++
	e.rec = st.clock
	st.order.ReplaceOrInsert(recency{e.rec, e.key, e.expiresAt})
	st.indexDeadline(e)
}

func (st *state) insert(e *entry) {
	st.entries[e.key] = e
	st.orderBytes += 4 + int64(len(e.key))
	st.link(e)
}

func (st *state) unlink(e *entry) {
	st.order.Delete(recency{rec: e.rec})
	if e.expiresAt > 0 {
		st.deadlines = st.deadlines.without(e)
	}
}

func (st *state) promote(e *entry, deadline int64) {
	if e.rec == st.clock && deadline <= e.expiresAt {
		return
	}
	st.unlink(e)
	e.expiresAt = max(e.expiresAt, deadline)
	st.link(e)
}

// Restore oldest first so each entry joins the newest end of both indexes.
func (st *state) setOrder(front []*entry) {
	for i := len(front) - 1; i >= 0; i-- {
		e := front[i]
		st.orderBytes += 4 + int64(len(e.key))
		st.link(e)
	}
}

type Store struct {
	mu  sync.Mutex
	cfg Config
	seq uint64
	state
}

func New(cfg Config) (*Store, error) {
	cfg = cfg.withDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &Store{cfg: cfg, state: newState(cfg)}, nil
}

func (s *Store) Config() Config { return s.cfg }

// Get returns a version and promotes the key in the LRU order.
func (s *Store) Get(key string, rev uint64) GetResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lookup(key, rev, true, false)
}

// Peek is Get without the LRU promotion. Replicated state machines use it so
// that reads, which are served by one replica only, never change eviction order.
func (s *Store) Peek(key string, rev uint64) GetResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lookup(key, rev, false, false)
}

func (s *Store) lookup(key string, rev uint64, touch, borrow bool) GetResult {
	e := s.entries[key]
	if e == nil {
		return GetResult{Status: GetMiss}
	}

	latest := e.latest()
	if rev == 0 {
		rev = latest
	}
	for _, v := range e.versions {
		if v.Rev == rev {
			if touch {
				s.promote(e, 0)
			}
			data := v.ref.data()
			if borrow {
				data = data[:len(data):len(data)]
			} else {
				data = clone(data)
			}
			return GetResult{Status: GetHit, Version: Version{Rev: v.Rev, Data: data}, LatestRev: latest}
		}
	}
	return GetResult{Status: GetVersionNotFound, LatestRev: latest}
}

// CanAllocateRevisions checks whether the sequence can accommodate count
// writes. The Raft owner serializes the reservation and the writes it covers.
func (s *Store) CanAllocateRevisions(count int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return uint64(count) <= math.MaxUint64-s.seq
}

// Put stores data without expiration metadata.
// The master StateMachine will use PutWithExpiration instead.
func (s *Store) Put(key string, data []byte, expectedRev *uint64) (PutResult, error) {
	return s.put(key, data, expectedRev, 0, nil)
}

// PutWithAdmission plans the write and its evictions before changing any state.
// After validation, admit receives evicted keys in LRU order, the written
// key's trimmed revisions, and the assigned revision. An error leaves values,
// revisions and LRU order unchanged. The callback runs under the store lock
// and must not call back into Store.
func (s *Store) PutWithAdmission(key string, data []byte, expectedRev *uint64, admit func(evicted []string, trimmed []uint64, rev uint64) error) (PutResult, error) {
	return s.put(key, data, expectedRev, 0, admit)
}

// PutWithExpiration uses a replicated absolute deadline shared by all versions.
func (s *Store) PutWithExpiration(key string, data []byte, expectedRev *uint64, expiresAt int64) (PutResult, error) {
	return s.PutWithExpirationAndAdmission(key, data, expectedRev, expiresAt, nil)
}

// PutWithExpirationAndAdmission combines TTL with atomic admission of evictions and the write.
func (s *Store) PutWithExpirationAndAdmission(key string, data []byte, expectedRev *uint64, expiresAt int64, admit func(evicted []string, trimmed []uint64, rev uint64) error) (PutResult, error) {
	if expiresAt <= 0 {
		return PutResult{}, fmt.Errorf("store: expiration deadline must be positive")
	}
	return s.put(key, data, expectedRev, expiresAt, admit)
}

func (s *Store) put(key string, data []byte, expectedRev *uint64, expiresAt int64, admit func(evicted []string, trimmed []uint64, rev uint64) error) (PutResult, error) {
	if !s.cfg.fitsRecord(key, data) {
		return PutResult{Status: PutTooLarge}, nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	e := s.entries[key]
	var latest uint64
	if e != nil {
		latest = e.latest()
	}
	if expectedRev != nil && *expectedRev != latest {
		return PutResult{Status: PutConflict, Rev: latest}, nil
	}
	if s.seq == math.MaxUint64 {
		return PutResult{}, ErrRevisionsExhausted
	}

	rev := s.seq + 1
	var old []stored
	used := s.used + int64(versionOverhead+len(data))
	if e == nil {
		used += int64(keyOverhead + len(key))
	} else {
		old = e.versions
	}
	first := max(0, len(old)+1-s.cfg.MaxVersions)
	for _, v := range old[:first] {
		used -= int64(versionOverhead + v.dataLen())
	}

	var victims []*entry
	if used > s.cfg.MaxBytes {
		s.order.Ascend(func(it recency) bool {
			if victim := s.entries[it.key]; victim != e {
				victims = append(victims, victim)
				used -= victim.size
			}
			return used > s.cfg.MaxBytes
		})
	}
	for used > s.cfg.MaxBytes && first < len(old) {
		used -= int64(versionOverhead + old[first].dataLen())
		first++
	}

	if admit != nil {
		evicted := make([]string, len(victims))
		for i, victim := range victims {
			evicted[i] = victim.key
		}
		trimmed := make([]uint64, first)
		for i, v := range old[:first] {
			trimmed[i] = v.Rev
		}
		if err := admit(evicted, trimmed, rev); err != nil {
			return PutResult{}, err
		}
	}
	for _, victim := range victims {
		s.remove(victim)
	}
	s.appendVersion(key, Version{Rev: rev, Data: data}, expiresAt, first)
	return PutResult{Status: PutOK, Rev: rev}, nil
}

// Append only after admission: rejected writes must not alter either tree or the arena.
func (s *Store) appendVersion(key string, v Version, expiresAt int64, first int) {
	e := s.entries[key]
	if e == nil {
		e = &entry{key: key, expiresAt: expiresAt}
		s.insert(e)
	} else {
		s.promote(e, expiresAt)
	}
	next := make([]stored, len(e.versions)-first+1)
	copy(next, e.versions[first:])
	next[len(next)-1] = stored{Rev: v.Rev, ref: s.arena.add(key, v.Rev, v.Data)}
	s.dropVersions(e.versions[:first])
	e.versions = next
	s.resize(e)
	s.seq = v.Rev
	s.reclaim()
}

func (s *Store) dropVersions(vs []stored) {
	for _, v := range vs {
		s.arena.drop(v.ref)
	}
}

func (s *Store) Delete(key string, rev uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	e := s.entries[key]
	if e == nil {
		return false
	}
	if rev == 0 {
		s.remove(e)
		s.reclaim()
		return true
	}
	for i, v := range e.versions {
		if v.Rev == rev {
			s.arena.drop(v.ref)
			e.versions = append(e.versions[:i:i], e.versions[i+1:]...)
			if len(e.versions) == 0 {
				s.remove(e)
			} else {
				s.resize(e)
			}
			s.reclaim()
			return true
		}
	}
	return false
}

func (s *Store) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return Stats{Keys: len(s.entries), Bytes: s.used}
}

func (s *Store) resize(e *entry) {
	size := e.computeSize()
	s.used += size - e.size
	e.size = size
}

func (s *Store) remove(e *entry) {
	s.dropVersions(e.versions)
	s.used -= e.size
	s.unlink(e)
	delete(s.entries, e.key)
	s.orderBytes -= 4 + int64(len(e.key))
}

func clone(b []byte) []byte { return append([]byte(nil), b...) }
