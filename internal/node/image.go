package node

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"

	"github.com/OraCache/oracache/internal/replication"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/shardraft"
)

// A u32 LE length and the node checkpoint JSON without Store follow the magic.
// The Store image follows verbatim, including its LRU order and deadlines.
const stateImageMagic = "ORACNSM2"

type stateImage struct {
	store   *store.Image
	encoded func() ([]byte, error)
	// Only images validated by this receiver are installable.
	identity *replication.State
	metadata stateCheckpoint
}

var _ interface {
	CaptureImage() shardraft.SnapshotImage
	ReadImage(context.Context, io.Reader, int64) (shardraft.SnapshotImage, error)
	RestoreImage(shardraft.SnapshotImage) error
} = (*StateMachine)(nil)

// CaptureImage runs between applies. Size and concurrent sends share one encoding.
func (m *StateMachine) CaptureImage() shardraft.SnapshotImage {
	encode := m.captureCheckpoint(nil)
	return &stateImage{store: m.s.CaptureImage(), encoded: sync.OnceValues(func() ([]byte, error) {
		if encode == nil {
			return nil, nil
		}
		var buf bytes.Buffer
		if err := encode(context.Background(), &buf); err != nil {
			return nil, err
		}
		if uint64(buf.Len()) > math.MaxUint32 {
			return nil, errors.New("node: image metadata too large")
		}
		return buf.Bytes(), nil
	})}
}

func (i *stateImage) Size() (int64, error) {
	metadata, err := i.encoded()
	return int64(len(stateImageMagic)+4+len(metadata)) + i.store.Size(), err
}

func (i *stateImage) WriteImage(ctx context.Context, w io.Writer) error {
	metadata, err := i.encoded()
	if err != nil {
		return err
	}
	var head [len(stateImageMagic) + 4]byte
	copy(head[:], stateImageMagic)
	binary.LittleEndian.PutUint32(head[len(stateImageMagic):], uint32(len(metadata)))
	if _, err := w.Write(head[:]); err != nil {
		return err
	}
	if _, err := w.Write(metadata); err != nil {
		return err
	}
	return i.store.WriteImage(ctx, w)
}

// ReadImage runs on the transport goroutine, never against live replication state.
func (m *StateMachine) ReadImage(ctx context.Context, r io.Reader, size int64) (shardraft.SnapshotImage, error) {
	var head [len(stateImageMagic) + 4]byte
	if size < int64(len(head)) {
		return nil, errors.New("node: image shorter than its header")
	}
	if _, err := io.ReadFull(r, head[:]); err != nil {
		return nil, err
	}
	if string(head[:len(stateImageMagic)]) != stateImageMagic {
		return nil, errors.New("node: bad image magic")
	}
	n := int64(binary.LittleEndian.Uint32(head[len(stateImageMagic):]))
	if n > size-int64(len(head)) {
		return nil, errors.New("node: invalid image metadata length")
	}
	data, err := io.ReadAll(io.LimitReader(r, n))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) != n {
		return nil, io.ErrUnexpectedEOF
	}
	var c stateCheckpoint
	if n != 0 {
		if err := json.Unmarshal(data, &c); err != nil {
			return nil, err
		}
		if (c.Format != 2 && c.Format != 3) || len(c.Store) != 0 || (c.Format == 3) != (len(c.Idempotency) != 0) {
			return nil, errors.New("node: invalid image metadata")
		}
	}
	if (len(c.Replication) != 0) != m.imageIdentity.Configured() {
		return nil, errors.New("node: image replication state does not match this node")
	}
	if err := c.prepare(m.imageIdentity, m.snapshotLimit); err != nil {
		return nil, err
	}
	c.Replication = nil // The detached state now owns the decoded outbox.
	read := m.s.ReadImage
	if c.restored.Config().SourceRegion != "" {
		read = m.s.ReadReplicaImage
	}
	st, err := read(ctx, r, size-int64(len(head))-n)
	if err != nil {
		return nil, err
	}
	return &stateImage{store: st, identity: m.imageIdentity, metadata: c, encoded: func() ([]byte, error) { return data, nil }}, nil
}

func (m *StateMachine) RestoreImage(image shardraft.SnapshotImage) error {
	img, ok := image.(*stateImage)
	if !ok || img == nil || img.identity != m.imageIdentity {
		return fmt.Errorf("node: unsupported snapshot image %T", image)
	}
	if err := m.s.RestoreImage(img.store); err != nil {
		return err
	}
	m.installMetadata(&img.metadata)
	return nil
}

// restoreInline installs an image carried inside Snapshot.Data by a transport
// that cannot stream.
func (m *StateMachine) restoreInline(data []byte) error {
	img, err := m.ReadImage(context.Background(), bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return err
	}
	return m.RestoreImage(img)
}
