package store

import (
	"bytes"
	"container/list"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math"
)

// Format 2 encodes keys as base64 too. JSON escaping could otherwise turn
// each byte of a key into six bytes, even for a valid UTF-8 key.
const checkpointFormat = 2

// MaxCheckpointBytes bounds the complete JSON image of a full Store.
// Each base64 string adds at most 4*n/3 + 8/3 bytes inside its quotes.
// A key's JSON syntax costs 24 bytes, a version's at most 39 (20-digit
// revision, quotes and comma), or 41 with null. These fit in 4/3 of the
// 64 and 32 bytes already charged to Store. The header fits in 256 bytes.
func (s *Store) MaxCheckpointBytes() int64 {
	const header = 256
	n := s.cfg.MaxBytes
	if n > math.MaxInt64-n/3-header {
		return math.MaxInt64
	}
	return header + n + n/3
}

type checkpoint struct {
	Format int    `json:"format"`
	Config Config `json:"config"`
	// Seq is the global revision counter; it also covers deleted revisions.
	Seq uint64 `json:"seq"`
	// Keys are ordered from most to least recently written (LRU front to back).
	Keys []checkpointKey `json:"keys"`
}

type checkpointKey struct {
	Key      string              `json:"key"`
	Versions []checkpointVersion `json:"versions"`
}

type checkpointVersion struct {
	Rev  uint64 `json:"rev"`
	Data []byte `json:"data"`
}

// Each size includes a trailing comma. The last version's comma replaces
// the key's trailing comma. Only BEGIN needs this exact accounting.
func versionBytes(v Version) int64 {
	n := len(`{"rev":0,"data":},`)
	for rev := v.Rev; rev >= 10; rev /= 10 {
		n++
	}
	if v.Data == nil {
		return int64(n + len("null"))
	}
	return int64(n + 2 + base64.StdEncoding.EncodedLen(len(v.Data)))
}

func (e *entry) checkpointSize() int64 {
	n := int64(len(`{"key":"","versions":[]}`) + base64.StdEncoding.EncodedLen(len(e.key)))
	for _, v := range e.versions {
		n += versionBytes(v)
	}
	return n
}

// CaptureCheckpoint freezes LRU order and the retained version lists. Store
// owns each payload and never mutates its bytes. Put, Delete and replica
// updates build new version lists before publishing them.
func (s *Store) CaptureCheckpoint() func(context.Context, io.Writer) error {
	image, err := s.CaptureSubset(nil, math.MaxInt64)
	if err != nil {
		return func(context.Context, io.Writer) error { return err }
	}
	return image.encode
}

// CheckpointImage holds immutable versions until the caller encodes them.
type CheckpointImage struct {
	Size   int64 // exact for a filtered image, upper bound for the full Store
	encode func(context.Context, io.Writer) error
}

func (image *CheckpointImage) Bytes() ([]byte, error) {
	var buf bytes.Buffer
	if err := image.encode(context.Background(), &buf); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// CaptureSubset freezes matching keys in one pass. A nil filter captures
// the full Store without walking the version lists in the Raft owner loop.
func (s *Store) CaptureSubset(keep func(string) bool, limit int64) (*CheckpointImage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	type frozenKey struct {
		key      string
		versions []Version
	}
	header, err := json.Marshal(checkpoint{Format: checkpointFormat, Config: s.cfg, Seq: s.seq, Keys: []checkpointKey{}})
	if err != nil {
		return nil, err
	}
	size := int64(len(header))
	var keys []frozenKey
	if keep == nil {
		size += s.used + s.used/3
		keys = make([]frozenKey, 0, len(s.entries))
	}
	if size > limit {
		return nil, ErrNoSpace
	}
	for el := s.lru.Front(); el != nil; el = el.Next() {
		e := el.Value.(*entry)
		if keep != nil {
			if !keep(e.key) {
				continue
			}
			size += e.checkpointSize()
			if len(keys) == 0 {
				size-- // no comma after the last key
			}
			if size > limit {
				return nil, ErrNoSpace
			}
		}
		keys = append(keys, frozenKey{e.key, e.versions})
	}
	encode := func(ctx context.Context, w io.Writer) error {
		if grower, ok := w.(interface{ Grow(int) }); ok && size <= math.MaxInt {
			grower.Grow(int(size))
		}
		// Leave the empty keys array open and emit its closing ]} after the loop.
		if _, err := w.Write(header[:len(header)-2]); err != nil {
			return err
		}
		var versions []checkpointVersion
		for i, k := range keys {
			if err := ctx.Err(); err != nil {
				return err
			}
			versions = versions[:0]
			for _, v := range k.versions {
				versions = append(versions, checkpointVersion{Rev: v.Rev, Data: v.Data})
			}
			key := base64.StdEncoding.EncodeToString([]byte(k.key))
			data, err := json.Marshal(checkpointKey{Key: key, Versions: versions})
			if err != nil {
				return err
			}
			if i > 0 {
				if _, err := io.WriteString(w, ","); err != nil {
					return err
				}
			}
			if _, err = w.Write(data); err != nil {
				return err
			}
		}
		_, err := io.WriteString(w, "]}")
		return err
	}
	return &CheckpointImage{Size: size, encode: encode}, nil
}

func (s *Store) Checkpoint() ([]byte, error) {
	image, err := s.CaptureSubset(nil, math.MaxInt64)
	if err != nil {
		return nil, err
	}
	return image.Bytes()
}

// Restore validates data completely and then replaces the whole state. On any
// error the current state is untouched. The checkpoint must have been taken
// with the same Config, otherwise eviction would no longer be deterministic.
func (s *Store) Restore(data []byte) error {
	return s.RestoreWithImport(data, nil, false)
}

// RestoreWithImport validates both the live data and the optional reserved
// import before publishing either. The node keeps its original Store pointer.
func (s *Store) RestoreWithImport(data []byte, staged *Store, allowEviction bool) error {
	var c checkpoint
	if err := json.Unmarshal(data, &c); err != nil {
		return fmt.Errorf("store: decode checkpoint: %w", err)
	}
	if c.Format != 1 && c.Format != checkpointFormat {
		return fmt.Errorf("store: unsupported checkpoint format %d", c.Format)
	}
	if c.Config != s.cfg {
		return fmt.Errorf("store: checkpoint config %+v differs from store config %+v", c.Config, s.cfg)
	}
	entries := make(map[string]*entry, len(c.Keys))
	lru := list.New()
	var used int64
	for _, k := range c.Keys {
		if c.Format == checkpointFormat {
			raw, err := base64.StdEncoding.DecodeString(k.Key)
			if err != nil {
				return fmt.Errorf("store: invalid encoded checkpoint key: %w", err)
			}
			k.Key = string(raw)
		}
		if k.Key == "" || entries[k.Key] != nil {
			return fmt.Errorf("store: checkpoint has an empty or duplicate key")
		}
		if n := len(k.Versions); n == 0 || n > s.cfg.MaxVersions {
			return fmt.Errorf("store: checkpoint key %q has %d versions", k.Key, n)
		}
		e := &entry{key: k.Key}
		var prev uint64
		for _, v := range k.Versions {
			if v.Rev <= prev || v.Rev > c.Seq || len(v.Data) > s.cfg.MaxValueBytes {
				return fmt.Errorf("store: checkpoint key %q has an invalid version", k.Key)
			}
			prev = v.Rev
			e.versions = append(e.versions, Version{Rev: v.Rev, Data: clone(v.Data)})
		}
		e.size = e.computeSize()
		used += e.size
		e.elem = lru.PushBack(e)
		entries[k.Key] = e
	}
	if used > s.cfg.MaxBytes {
		return fmt.Errorf("store: checkpoint uses %d bytes, over the %d limit", used, s.cfg.MaxBytes)
	}

	next := Store{cfg: s.cfg, entries: entries, used: used}
	if err := next.ReserveImport(staged, allowEviction); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq, s.entries, s.lru, s.used, s.reserved = c.Seq, entries, lru, used, next.reserved
	return nil
}
