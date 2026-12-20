package store

import "fmt"

// PutReplicated applies a source-assigned version. The source sends evictions
// separately, because its LRU also accounts for reads.
func (s *Store) PutReplicated(key string, version Version) error {
	if key == "" || !s.cfg.fitsRecord(key, version.Data) {
		return fmt.Errorf("store: invalid replicated key or value size")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if version.Rev <= s.seq {
		return fmt.Errorf("store: replicated revision %d must follow %d", version.Rev, s.seq)
	}
	first := 0
	if e := s.entries[key]; e != nil {
		first = max(0, len(e.versions)+1-s.cfg.MaxVersions)
	}
	s.appendVersion(key, version, 0, first)
	return nil
}

func (s *Store) Versions(key string) []Version {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []Version
	if e := s.entries[key]; e != nil {
		for _, v := range e.versions {
			out = append(out, Version{Rev: v.Rev, Data: clone(v.ref.data())})
		}
	}
	return out
}

func (s *Store) ReplaceVersions(key string, versions []Version) error {
	if key == "" || len(versions) > s.cfg.MaxVersions {
		return fmt.Errorf("store: invalid replacement key or version count")
	}
	var prev uint64
	for _, v := range versions {
		if v.Rev <= prev || !s.cfg.fitsRecord(key, v.Data) {
			return fmt.Errorf("store: invalid replacement version")
		}
		prev = v.Rev
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if old := s.entries[key]; old != nil {
		s.remove(old)
	}
	if len(versions) == 0 {
		s.reclaim()
		return nil
	}
	e := &entry{key: key}
	for _, v := range versions {
		e.versions = append(e.versions, stored{Rev: v.Rev, ref: s.arena.add(key, v.Rev, v.Data)})
	}
	s.insert(e)
	s.resize(e)
	s.reclaim()
	if prev > s.seq {
		s.seq = prev
	}
	return nil
}
