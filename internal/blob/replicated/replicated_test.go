package replicated

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/ngntu10/Go-S3-Engine/internal/blob"
	"github.com/ngntu10/Go-S3-Engine/internal/blob/grpcnode"
	"github.com/ngntu10/Go-S3-Engine/internal/blob/localfs"
	"github.com/ngntu10/Go-S3-Engine/internal/blob/storagepb"
)

type testStorageNode struct {
	mu      sync.Mutex
	local   *localfs.Store
	lis     *bufconn.Listener
	srv     *grpc.Server
	running bool
}

func newTestStorageNode(t *testing.T) (*testStorageNode, storagepb.StorageNodeClient) {
	t.Helper()
	local, err := localfs.New(localfs.Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("localfs.New: %v", err)
	}
	tn := &testStorageNode{local: local}
	tn.start()
	t.Cleanup(tn.stop)

	dialer := func(ctx context.Context, _ string) (net.Conn, error) {
		tn.mu.Lock()
		running := tn.running
		lis := tn.lis
		tn.mu.Unlock()
		if !running || lis == nil {
			return nil, errors.New("storage node stopped")
		}
		return lis.DialContext(ctx)
	}
	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(dialer),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	return tn, storagepb.NewStorageNodeClient(conn)
}

func (tn *testStorageNode) start() {
	tn.mu.Lock()
	defer tn.mu.Unlock()
	if tn.running {
		return
	}
	lis := bufconn.Listen(1024 * 1024)
	srv := grpc.NewServer()
	storagepb.RegisterStorageNodeServer(srv, grpcnode.NewServer(tn.local))
	tn.lis = lis
	tn.srv = srv
	tn.running = true
	go func() {
		_ = srv.Serve(lis)
	}()
}

func (tn *testStorageNode) stop() {
	tn.mu.Lock()
	if !tn.running {
		tn.mu.Unlock()
		return
	}
	srv := tn.srv
	lis := tn.lis
	tn.running = false
	tn.srv = nil
	tn.lis = nil
	tn.mu.Unlock()

	srv.Stop()
	_ = lis.Close()
}

func TestReplicatedStore_QuorumFallbackRepairAndGC(t *testing.T) {
	ctx := context.Background()

	n0, c0 := newTestStorageNode(t)
	n1, c1 := newTestStorageNode(t)
	n2, c2 := newTestStorageNode(t)

	store, err := NewWithClients(Config{
		Addrs:            []string{"node-0", "node-1", "node-2"},
		WriteQuorum:      2,
		NodeCooldown:     150 * time.Millisecond,
		RepairBaseDelay:  50 * time.Millisecond,
		RepairMaxRetries: 8,
	}, []storagepb.StorageNodeClient{c0, c1, c2})
	if err != nil {
		t.Fatalf("NewWithClients: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	// 1. Healthy 3-node Put, Open, OpenRange, CheckWatermark, DiskUsage, WalkBlobs dedup
	payload := bytes.Repeat([]byte("quorum-blob-data-"), 9000) // ~153 KiB (> 2 chunks)
	sumMD5 := md5.Sum(payload)
	sumSHA := sha256.Sum256(payload)

	if err := store.CheckWatermark(ctx, int64(len(payload))); err != nil {
		t.Fatalf("CheckWatermark: %v", err)
	}
	usage, err := store.DiskUsage(ctx)
	if err != nil || usage.FreeBytes == 0 {
		t.Fatalf("DiskUsage: stats=%+v err=%v", usage, err)
	}

	res, err := store.Put(ctx, bytes.NewReader(payload), blob.WriteOptions{
		RequestID:      "req-1",
		ExpectedSize:   int64(len(payload)),
		ExpectedMD5:    hex.EncodeToString(sumMD5[:]),
		ExpectedSHA256: hex.EncodeToString(sumSHA[:]),
	})
	if err != nil {
		t.Fatalf("Put (healthy 3/3): %v", err)
	}

	rc, err := store.Open(ctx, res.BlobID)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	got, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("Open mismatch: len=%d err=%v", len(got), err)
	}

	rangeRC, err := store.OpenRange(ctx, res.BlobID, 1000, 4096)
	if err != nil {
		t.Fatalf("OpenRange: %v", err)
	}
	gotRange, err := io.ReadAll(rangeRC)
	_ = rangeRC.Close()
	if err != nil || !bytes.Equal(gotRange, payload[1000:5096]) {
		t.Fatalf("OpenRange mismatch: len=%d err=%v", len(gotRange), err)
	}

	walkCount := 0
	if err := store.WalkBlobs(ctx, func(m blob.BlobMeta) error {
		if m.BlobID == res.BlobID {
			walkCount++
		}
		return nil
	}); err != nil {
		t.Fatalf("WalkBlobs: %v", err)
	}
	if walkCount != 1 {
		t.Fatalf("WalkBlobs dedup failed: saw blob %d times, want 1", walkCount)
	}

	// 2. Kill node-2: W=2 Put must succeed, R=1 fallback reads must succeed across round-robin
	n2.stop()

	payload2 := bytes.Repeat([]byte("degraded-write-"), 6000) // ~90 KiB
	res2, err := store.Put(ctx, bytes.NewReader(payload2), blob.WriteOptions{
		RequestID:    "req-2",
		ExpectedSize: int64(len(payload2)),
	})
	if err != nil {
		t.Fatalf("Put (2/3 alive, W=2): %v", err)
	}

	// Read 3 times so round-robin exercises fallback past the stopped node.
	for i := 0; i < 3; i++ {
		r, err := store.Open(ctx, res2.BlobID)
		if err != nil {
			t.Fatalf("Open fallback attempt %d: %v", i, err)
		}
		data, err := io.ReadAll(r)
		_ = r.Close()
		if err != nil || !bytes.Equal(data, payload2) {
			t.Fatalf("Open fallback attempt %d mismatch: len=%d err=%v", i, len(data), err)
		}
	}

	// 3. Kill node-1 too (only 1/3 alive < W=2): Put must fail with blob.ErrUnavailable
	n1.stop()
	_, err = store.Put(ctx, bytes.NewReader([]byte("should-fail")), blob.WriteOptions{
		RequestID:    "req-3",
		ExpectedSize: 11,
	})
	if !errors.Is(err, blob.ErrUnavailable) {
		t.Fatalf("Put (1/3 alive): got err=%v, want blob.ErrUnavailable", err)
	}

	// 4. Restart node-1 and node-2: Hinted Handoff should repair res2 onto node-2
	n1.start()
	n2.start()

	waitForLocalBlob(t, n2.local, res2.BlobID, payload2, 3*time.Second)

	// 5. Trigger Read-Repair: wipe res2 from node-0's local disk, then read until node-0 hits NotFound
	if err := n0.local.Delete(ctx, res2.BlobID); err != nil {
		t.Fatalf("n0.local.Delete: %v", err)
	}
	for i := 0; i < 3; i++ {
		r, err := store.Open(ctx, res2.BlobID)
		if err != nil {
			t.Fatalf("Open for read-repair %d: %v", i, err)
		}
		_, _ = io.Copy(io.Discard, r)
		_ = r.Close()
	}
	waitForLocalBlob(t, n0.local, res2.BlobID, payload2, 3*time.Second)

	// 6. Distributed GC Delete removes blob across all nodes
	if err := store.Delete(ctx, res.BlobID); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := store.Open(ctx, res.BlobID); !errors.Is(err, blob.ErrNotFound) {
		t.Fatalf("Open after Delete: got err=%v, want blob.ErrNotFound", err)
	}
}

func waitForLocalBlob(t *testing.T, local *localfs.Store, blobID string, want []byte, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		rc, err := local.Open(context.Background(), blobID)
		if err == nil {
			got, readErr := io.ReadAll(rc)
			_ = rc.Close()
			if readErr == nil && bytes.Equal(got, want) {
				return
			}
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for blob %s to be repaired on node", blobID)
}
