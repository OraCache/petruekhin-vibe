package node

import (
	"bytes"
	"context"
	"testing"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	rpb "github.com/OraCache/oracache/gen/replication/v1"
	spb "github.com/OraCache/oracache/gen/shardraft/v1"
	"github.com/OraCache/oracache/internal/replication"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/shardraft"
	"google.golang.org/protobuf/proto"
)

func imageOf(t *testing.T, m *StateMachine) []byte {
	t.Helper()
	return encodeImage(t, m.CaptureImage())
}

func encodeImage(t *testing.T, img shardraft.SnapshotImage) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := img.WriteImage(context.Background(), &buf); err != nil {
		t.Fatal(err)
	}
	if size, err := img.Size(); err != nil || size != int64(buf.Len()) {
		t.Fatalf("size %d (%v), wrote %d", size, err, buf.Len())
	}
	return buf.Bytes()
}

func readImage(m *StateMachine, data []byte) (shardraft.SnapshotImage, error) {
	return m.ReadImage(context.Background(), bytes.NewReader(data), int64(len(data)))
}

// The outbox position and the Store are one image. The image is frozen at
// capture: later writes and ACKs do not change it.
func TestImageCarriesStoreAndOutboxAtTheCapturePoint(t *testing.T) {
	ctx := context.Background()
	src := replicationMachine(t, true, 10)
	for _, k := range []string{"a", "b"} {
		if _, err := src.Put(ctx, &pb.PutRequest{Key: k, Data: []byte("v-" + k)}); err != nil {
			t.Fatal(err)
		}
	}
	want, err := src.Checkpoint() // JSON of the same point
	if err != nil {
		t.Fatal(err)
	}
	captured := src.CaptureImage()
	if _, err := src.AckOutbox(&rpb.AckOutboxRequest{Id: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := src.Put(ctx, &pb.PutRequest{Key: "c", Data: []byte("late")}); err != nil {
		t.Fatal(err)
	}

	dst := replicationMachine(t, true, 10)
	if _, err := dst.Put(ctx, &pb.PutRequest{Key: "stale", Data: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	img := encodeImage(t, captured)
	read, err := readImage(dst, img)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := dst.Checkpoint(); bytes.Contains(got, []byte(`"stale"`)) == false {
		t.Fatal("reading an image changed live state")
	}
	if err := dst.RestoreImage(read); err != nil {
		t.Fatal(err)
	}
	if got, _ := dst.Checkpoint(); !bytes.Equal(got, want) {
		t.Fatalf("restored state differs from the capture point\n got %s\nwant %s", got, want)
	}
	if dst.outboxPending["b"].Load() != 2 || !hasPending(t, dst) {
		t.Fatal("outbox position was not restored")
	}
	// The same bytes also install through the inline Snapshot.Data path.
	inline := replicationMachine(t, true, 10)
	if err := inline.Restore(img); err != nil {
		t.Fatal(err)
	}
	if got, _ := inline.Checkpoint(); !bytes.Equal(got, want) {
		t.Fatal("inline image restored a different state")
	}
}

func TestImageStreamsPlainStoreVerbatim(t *testing.T) {
	m := plainMachine(t)
	putReplicationKey(t, m, "key", []byte("value"))
	var want bytes.Buffer
	if err := m.s.CaptureImage().WriteImage(t.Context(), &want); err != nil {
		t.Fatal(err)
	}
	if got := imageOf(t, m); !bytes.Equal(got[len(stateImageMagic)+4:], want.Bytes()) {
		t.Fatal("plain node image must contain just the header and the original Store image")
	}
}

func TestImageRestoresProtectedPutAndReadDeadline(t *testing.T) {
	for _, src := range []*StateMachine{plainMachine(t), replicationMachine(t, true, 10)} {
		req := &spb.PutWithExpirationRequest{
			Request:         &pb.PutRequest{Key: "key", IdempotencyKey: new("request"), Data: []byte("value")},
			ExpiresAtUnixMs: 100,
		}
		first, err := src.ApplyIdempotent(req, 0, 4096)
		if err != nil {
			t.Fatal(err)
		}
		cost, pending := src.idempotencyBytes, src.replication.Pending("b")
		captured := src.CaptureImage()
		src.ExpireIdempotencyRecords(retentionSeconds + 1)
		img := encodeImage(t, captured)
		broken := bytes.Replace(img, []byte(`"Expires":301`), []byte(`"Expires":0  `), 1)
		if err := src.Restore(broken); err == nil || src.HasIdempotencyRecords() {
			t.Fatal("invalid replay metadata changed state")
		}
		if err := src.Restore(img); err != nil {
			t.Fatal(err)
		}
		replay, err := src.ApplyIdempotent(req, 0, 4096)
		if err != nil || !proto.Equal(replay, first) || src.idempotencyBytes != cost || src.replication.Pending("b") != pending {
			t.Fatalf("replay = %v, cost = %d, error = %v", replay, src.idempotencyBytes, err)
		}
		got, err := src.GetBorrowed(t.Context(), &pb.GetRequest{Key: "key"})
		reads := src.reads.Drain(10)
		if err != nil || len(reads) != 1 || reads[0].Key != "key" || reads[0].ObservedRev != got.GetRev() {
			t.Fatalf("borrowed get = %v, reads = %v, error = %v", got, reads, err)
		}
		expired, err := src.Expire(&spb.ExpireRequest{CutoffUnixMs: 100, Limit: 1})
		if err != nil || len(expired.GetExpiredKeys()) != 1 {
			t.Fatalf("expire = %v, error = %v", expired, err)
		}
	}
}

func TestImageRejectionLeavesStateUntouched(t *testing.T) {
	ctx := context.Background()
	src := replicationMachine(t, true, 10)
	if _, err := src.Put(ctx, &pb.PutRequest{Key: "k", Data: []byte("v")}); err != nil {
		t.Fatal(err)
	}
	img := imageOf(t, src)

	dst := replicationMachine(t, true, 10)
	if _, err := dst.Put(ctx, &pb.PutRequest{Key: "keep", Data: []byte("me")}); err != nil {
		t.Fatal(err)
	}
	before, _ := dst.Checkpoint()
	same := func() {
		t.Helper()
		if after, _ := dst.Checkpoint(); !bytes.Equal(before, after) {
			t.Fatal("rejected image changed state")
		}
	}
	for name, data := range map[string][]byte{
		"wrong identity": bytes.Replace(img, []byte("a/0/1"), []byte("a/0/2"), 1),
		"truncated":      img[:len(img)-1],
		"magic":          append([]byte("XXXXXXXX"), img[8:]...),
		"short":          img[:6],
		"trailing":       append(bytes.Clone(img), 1),
	} {
		if read, err := readImage(dst, data); err == nil {
			if err := dst.RestoreImage(read); err == nil {
				t.Errorf("%s: accepted", name)
			}
		}
		same()
		if err := dst.Restore(data); err == nil {
			t.Errorf("%s: inline Restore accepted", name)
		}
		same()
	}
	// A node without replication cannot take an image that carries an outbox, and
	// one with replication cannot take an image without it.
	plain := plainMachine(t)
	if _, err := readImage(plain, img); err == nil {
		t.Error("image with an outbox accepted by a node without replication")
	}
	if _, err := readImage(dst, imageOf(t, plain)); err == nil {
		t.Error("image without an outbox accepted by a node with replication")
	}
	same()
}

func plainMachine(t *testing.T) *StateMachine {
	t.Helper()
	s, err := store.New(store.Config{})
	if err != nil {
		t.Fatal(err)
	}
	return NewStateMachine(s, &replication.State{})
}
