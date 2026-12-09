package workers

import (
	"context"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ngntu10/Go-S3-Engine/internal/blob"
	"github.com/ngntu10/Go-S3-Engine/internal/blob/localfs"
	"github.com/ngntu10/Go-S3-Engine/internal/metadata"
)

type stubWorkerMeta struct {
	metadata.Store
	gcEntries   []metadata.GCEntry
	deletedGC   []string
	referenced  map[string]struct{}
}

func (s *stubWorkerMeta) ClaimExpiredGC(_ context.Context, _ int) ([]metadata.GCEntry, error) {
	return s.gcEntries, nil
}
func (s *stubWorkerMeta) DeleteGCEntries(_ context.Context, ids []string) error {
	s.deletedGC = append(s.deletedGC, ids...)
	return nil
}
func (s *stubWorkerMeta) FilterReferencedBlobs(_ context.Context, ids []string) (map[string]struct{}, error) {
	out := make(map[string]struct{})
	for _, id := range ids {
		if _, ok := s.referenced[id]; ok {
			out[id] = struct{}{}
		}
	}
	return out, nil
}
func (s *stubWorkerMeta) AbortStaleMultipartUploads(_ context.Context, _ time.Time, _ time.Duration) (int64, error) {
	return 1, nil
}
func (s *stubWorkerMeta) PruneClosedMultipartUploads(_ context.Context, _ time.Time) (int64, error) {
	return 2, nil
}

func TestWorkers_MainFlow(t *testing.T) {
	ctx := context.Background()
	store, err := localfs.New(localfs.Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("localfs.New: %v", err)
	}

	// Put 3 blobs: bLeased (protected by active reader), bGC (due for GC), bOrphan (old & unreferenced).
	bLeased, err := store.Put(ctx, strings.NewReader("leased"), blob.WriteOptions{ExpectedSize: 6})
	if err != nil {
		t.Fatalf("Put leased: %v", err)
	}
	bGC, err := store.Put(ctx, strings.NewReader("gc-me"), blob.WriteOptions{ExpectedSize: 5})
	if err != nil {
		t.Fatalf("Put gc: %v", err)
	}
	bOrphan, err := store.Put(ctx, strings.NewReader("orphan"), blob.WriteOptions{ExpectedSize: 6})
	if err != nil {
		t.Fatalf("Put orphan: %v", err)
	}

	// Age bOrphan's mtime to 3 hours ago so OrphanScanner reclaims it.
	orphanPath, _ := store.BlobPath(bOrphan.BlobID)
	oldTime := time.Now().Add(-3 * time.Hour)
	if err := os.Chtimes(orphanPath, oldTime, oldTime); err != nil {
		t.Fatalf("Chtimes: %v", err)
	}

	leases := blob.NewLeaseRegistry()
	release := leases.Acquire([]string{bLeased.BlobID})
	defer release()

	meta := &stubWorkerMeta{
		gcEntries: []metadata.GCEntry{
			{BlobID: bLeased.BlobID, NotBefore: time.Now().Add(-time.Minute)},
			{BlobID: bGC.BlobID, NotBefore: time.Now().Add(-time.Minute)},
		},
		referenced: map[string]struct{}{
			bLeased.BlobID: {},
		},
	}

	orphansDeleted := 0
	cfg := Config{
		GCDeleteRatePerSec: 1000,
		OrphanMinAge:       2 * time.Hour,
		OnOrphanDeleted:    func(n int) { orphansDeleted += n },
	}
	mgr := NewManager(store, meta, leases, slog.New(slog.NewTextHandler(io.Discard, nil)), cfg)

	// 1. GC Worker deletes bGC but skips bLeased.
	if err := mgr.RunGCOnce(ctx); err != nil {
		t.Fatalf("RunGCOnce: %v", err)
	}
	if len(meta.deletedGC) != 1 || meta.deletedGC[0] != bGC.BlobID {
		t.Fatalf("expected only bGC deleted, got %v", meta.deletedGC)
	}
	if _, err := store.Open(ctx, bLeased.BlobID); err != nil {
		t.Fatalf("leased blob must still exist: %v", err)
	}

	// 2. Orphan Scanner deletes bOrphan (> 2h & unreferenced) and increments metric callback.
	if err := mgr.RunOrphanScanOnce(ctx); err != nil {
		t.Fatalf("RunOrphanScanOnce: %v", err)
	}
	if orphansDeleted != 1 {
		t.Fatalf("expected 1 orphan deleted, got %d", orphansDeleted)
	}
	if _, err := store.Open(ctx, bOrphan.BlobID); err == nil {
		t.Fatal("expected orphan blob to be removed from disk")
	}

	// 3. Janitor & StartupCleanup succeed.
	if err := mgr.RunJanitorOnce(ctx); err != nil {
		t.Fatalf("RunJanitorOnce: %v", err)
	}
	if err := mgr.StartupCleanup(ctx); err != nil {
		t.Fatalf("StartupCleanup: %v", err)
	}
}
