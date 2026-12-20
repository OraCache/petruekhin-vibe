package store

import (
	"fmt"
	"math/rand/v2"
)

// The deadline index is a treap in LRU order. Random priorities only balance
// the tree; replicas always select the same oldest expired keys.
func (e *entry) refresh() *entry {
	e.minDeadline = e.expiresAt
	if e.older != nil {
		e.minDeadline = min(e.minDeadline, e.older.minDeadline)
	}
	if e.newer != nil {
		e.minDeadline = min(e.minDeadline, e.newer.minDeadline)
	}
	return e
}

func joinDeadlines(older, newer *entry) *entry {
	if older == nil {
		return newer
	}
	if newer == nil {
		return older
	}
	if older.priority > newer.priority {
		older.newer = joinDeadlines(older.newer, newer)
		return older.refresh()
	}
	newer.older = joinDeadlines(older, newer.older)
	return newer.refresh()
}

func (e *entry) without(target *entry) *entry {
	if e == target {
		return joinDeadlines(e.older, e.newer)
	}
	if target.rec < e.rec {
		e.older = e.older.without(target)
	} else {
		e.newer = e.newer.without(target)
	}
	return e.refresh()
}

func (s *state) indexDeadline(e *entry) {
	if e.expiresAt <= 0 {
		return
	}
	e.priority = rand.Uint64()
	e.older, e.newer, e.minDeadline = nil, nil, e.expiresAt
	s.deadlines = joinDeadlines(s.deadlines, e)
}

// InitializeBootstrapExpiration assigns deadlines to undated keys without changing LRU order.
func (s *Store) InitializeBootstrapExpiration(deadline int64) int64 {
	if deadline <= 0 {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var updated int64
	s.deadlines = nil
	s.order.Clone().Ascend(func(it recency) bool {
		e := s.entries[it.key]
		if e.expiresAt == 0 {
			e.expiresAt = deadline
			it.expiresAt = deadline
			s.order.ReplaceOrInsert(it)
			updated++
		}
		s.indexDeadline(e)
		return true
	})
	return updated
}

func (e *entry) expired(cutoff int64, limit int, keys []string) []string {
	if e == nil || e.minDeadline > cutoff || len(keys) == limit {
		return keys
	}
	keys = e.older.expired(cutoff, limit, keys)
	if len(keys) < limit && e.expiresAt <= cutoff {
		keys = append(keys, e.key)
	}
	return e.newer.expired(cutoff, limit, keys)
}

// Expire removes at most limit keys whose shared deadlines are <= cutoff.
// Removing a key removes all its versions.
func (s *Store) Expire(cutoff int64, limit int) ([]string, error) {
	return s.ExpireWithAdmission(cutoff, limit, nil)
}

// ExpireWithAdmission selects expired keys before changing the store.
// If admit fails, the store remains unchanged.
// The callback runs under the store lock and must not call Store methods
// or modify the supplied key slice.
func (s *Store) ExpireWithAdmission(cutoff int64, limit int, admit func([]string) error) ([]string, error) {
	if cutoff <= 0 {
		return nil, fmt.Errorf("store: expiration cutoff must be positive")
	}
	if limit <= 0 {
		return nil, fmt.Errorf("store: expiration limit must be positive")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	expired := s.deadlines.expired(cutoff, limit, nil)

	if len(expired) == 0 {
		return nil, nil
	}

	if admit != nil {
		if err := admit(expired); err != nil {
			return nil, err
		}
	}

	for _, key := range expired {
		s.remove(s.entries[key])
	}
	s.reclaim()
	return expired, nil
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
	return s.put(key, data, expectedRev, expiresAt, nil, admit)
}
