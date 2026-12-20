package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
)

func TestFullStoreFitsCheckpointBound(t *testing.T) {
	// 20-digit revisions, every base64 padding length, a key which would
	// expand sixfold with JSON escaping, and no free space in the Store.
	key := strings.Repeat("\x00", 4096)
	for _, n := range []int{0, 1, 2, 3, 10 << 10} {
		const versions = 100
		size := int64(keyOverhead + len(key) + versions*(versionOverhead+n))
		s := newStore(t, Config{MaxBytes: size, MaxVersions: versions, MaxValueBytes: max(1, n)})
		s.seq = math.MaxUint64 - versions
		value := strings.Repeat("x", n)
		for range versions {
			put(t, s, key, value, nil)
		}
		data, err := s.Checkpoint()
		if err != nil || s.Stats().Bytes != size || int64(len(data)) > s.MaxCheckpointBytes() {
			t.Fatalf("value %d: Store=%v, snapshot=%d, bound=%d: %v", n, s.Stats(), len(data), s.MaxCheckpointBytes(), err)
		}
		if err := s.Restore(data); err != nil || s.Peek(key, 0).LatestRev != math.MaxUint64 {
			t.Fatalf("restore value %d: %v", n, err)
		}
	}
}

func TestRestoreFormatOnePreservesPlainKeys(t *testing.T) {
	s := newStore(t, Config{MaxBytes: 1024, MaxVersions: 1, MaxValueBytes: 32})
	// A valid base64 spelling in format 1 still denotes a literal key.
	old := []byte(`{"format":1,"config":{"MaxBytes":1024,"MaxVersions":1,"MaxValueBytes":32},"seq":7,"keys":[{"key":"dGVzdA==","versions":[{"rev":7,"data":"eA=="}]}]}`)
	if err := s.Restore(old); err != nil {
		t.Fatal(err)
	}
	if got := s.Peek("dGVzdA==", 0); got.LatestRev != 7 || string(got.Version.Data) != "x" {
		t.Fatalf("lost legacy key: %v", got)
	}
}

func TestCheckpointSubsetExactSize(t *testing.T) {
	s := newStore(t, Config{})
	s.seq = math.MaxUint64 - 6
	for i, key := range []string{"ascii", "кириллица", "<>&\n\t", "a\u2028b", "quote\"\\", "ascii"} {
		put(t, s, key, string(make([]byte, i)), nil)
	}
	whole, err := s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(whole, []byte(`"data":null`)) {
		t.Fatal("empty value lost its format-2 null encoding")
	}
	all := func(string) bool { return true }
	if _, err := s.CaptureSubset(all, int64(len(whole)-1)); !errors.Is(err, ErrNoSpace) {
		t.Fatalf("over-limit image: %v", err)
	}
	image, err := s.CaptureSubset(all, int64(len(whole)))
	if err != nil || image.Size != int64(len(whole)) {
		t.Fatalf("wrong size at the exact limit: %v, %v", image, err)
	}
	if got, err := image.Bytes(); err != nil || !bytes.Equal(whole, got) {
		t.Fatalf("exact limit rejected or changed the image: %v", err)
	}
}

func TestCheckpointRestorePreservesEverything(t *testing.T) {
	cfg := Config{MaxVersions: 2, MaxValueBytes: 100, MaxBytes: 3 * (keyOverhead + 1 + 2*(versionOverhead+100))}
	src := newStore(t, cfg)
	v := string(bytes.Repeat([]byte("x"), 100))
	for _, k := range []string{"a", "b", "c", "a", "a"} {
		put(t, src, k, v, nil)
	}
	src.Delete("b", 0) // seq keeps counting past deleted revisions

	data, err := src.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	dst := newStore(t, cfg)
	put(t, dst, "junk", "junk", nil)
	if err := dst.Restore(data); err != nil {
		t.Fatal(err)
	}
	checkInvariants(t, dst)
	again, _ := dst.Checkpoint()
	if !bytes.Equal(data, again) {
		t.Fatalf("restore is not lossless:\n%s\n%s", data, again)
	}
	if dst.Peek("junk", 0).Status != GetMiss {
		t.Fatal("restore must replace old state")
	}
	if r := put(t, dst, "b", "new", nil); r.Rev != 6 {
		t.Fatalf("revision must continue after the deleted b (seq=5): %+v", r)
	}
	put(t, src, "b", "new", nil)

	// Identical follow-up writes evict identically: the same LRU order was restored.
	for _, k := range []string{"d", "e", "f"} {
		put(t, src, k, v, nil)
		put(t, dst, k, v, nil)
	}
	a, _ := src.Checkpoint()
	b, _ := dst.Checkpoint()
	if !bytes.Equal(a, b) {
		t.Fatalf("replicas diverged:\n%s\n%s", a, b)
	}
}

func TestRestoreRejectsBadCheckpointsAndKeepsState(t *testing.T) {
	s := newStore(t, Config{MaxVersions: 2})
	put(t, s, "k", "v", nil)
	good, _ := s.Checkpoint()
	other := newStore(t, Config{MaxVersions: 3})
	otherData, _ := other.Checkpoint()

	hdr := fmt.Sprintf(`"format":1,"config":{"MaxVersions":2,"MaxBytes":%d,"MaxValueBytes":10240}`, s.Config().MaxBytes)
	bad := map[string]string{
		"garbage":            "{",
		"invalid base64 key": fmt.Sprintf(`{%s,"seq":1,"keys":[{"key":"!","versions":[{"rev":1}]}]}`, strings.Replace(hdr, `"format":1`, `"format":2`, 1)),
		"format":             `{"format":9}`,
		"config":             string(otherData),
		"empty key":          fmt.Sprintf(`{%s,"seq":1,"keys":[{"key":"","versions":[{"rev":1}]}]}`, hdr),
		"rev over seq":       fmt.Sprintf(`{%s,"seq":1,"keys":[{"key":"k","versions":[{"rev":2}]}]}`, hdr),
		"unordered":          fmt.Sprintf(`{%s,"seq":3,"keys":[{"key":"k","versions":[{"rev":3},{"rev":2}]}]}`, hdr),
		"too many":           fmt.Sprintf(`{%s,"seq":3,"keys":[{"key":"k","versions":[{"rev":1},{"rev":2},{"rev":3}]}]}`, hdr),
	}
	for name, data := range bad {
		if err := s.Restore([]byte(data)); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
	after, _ := s.Checkpoint()
	if !bytes.Equal(good, after) {
		t.Fatal("failed restore modified the store")
	}
}

func TestFrozenCheckpointSurvivesMutationsAndRestore(t *testing.T) {
	s := newStore(t, Config{MaxVersions: 5})
	for _, v := range []string{"one", "two", "three", "four"} {
		put(t, s, "key", v, nil)
	}
	put(t, s, "other", "old", nil)
	want, err := s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	encode := s.CaptureCheckpoint()
	s.Delete("key", 4)
	put(t, s, "key", "changed", nil)
	s.Delete("key", 2)
	s.Get("other", 0)
	if err := s.ApplyReplicaBatch([]ReplicaChange{
		{Key: "key", Version: Version{Rev: 42, Data: []byte("replacement")}, Retained: 1},
	}); err != nil {
		t.Fatal(err)
	}
	s.Delete("other", 0)
	empty := newStore(t, s.Config())
	data, err := empty.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Restore(data); err != nil {
		t.Fatal(err)
	}
	var got bytes.Buffer
	if err := encode(context.Background(), &got); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(want, got.Bytes()) {
		t.Fatal("frozen order, history or counter changed")
	}
	if err := s.Restore(got.Bytes()); err != nil {
		t.Fatal(err)
	}
	if v := s.Peek("key", 2); string(v.Version.Data) != "two" || v.LatestRev != 4 {
		t.Fatal(v)
	}
	if r := put(t, s, "key", "five", nil); r.Rev != 6 {
		t.Fatal(r)
	}
}
