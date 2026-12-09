package workers

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/ngntu10/Go-S3-Engine/internal/blob"
	"github.com/ngntu10/Go-S3-Engine/internal/metadata"
)

const (
	defaultGCInterval          = 10 * time.Second
	defaultGCBatchSize         = 500
	defaultGCDeleteRatePerSec  = 100 // rate-limit disk unlinks so GC never starves request IOPS
	defaultOrphanInterval      = 1 * time.Hour
	defaultOrphanMinAge        = 2 * time.Hour
	defaultOrphanBatchSize     = 200
	defaultJanitorInterval     = 1 * time.Hour
	defaultMultipartMaxAge     = 7 * 24 * time.Hour
	defaultMultipartRetention  = 24 * time.Hour
	defaultGCGrace             = 15 * time.Minute
)

// Config tunes background maintenance worker intervals and rate limits.
type Config struct {
	GCInterval         time.Duration
	GCBatchSize        int
	GCDeleteRatePerSec int
	OrphanInterval     time.Duration
	OrphanMinAge       time.Duration
	OrphanBatchSize    int
	JanitorInterval    time.Duration
	MultipartMaxAge    time.Duration
	MultipartRetention time.Duration
	GCGrace            time.Duration
	OnOrphanDeleted    func(count int)
}

// Manager runs all off-request-path maintenance workers (GC, Orphan Scanner, Multipart Janitor, Startup Cleanup).
type Manager struct {
	blobs  blob.Store
	meta   metadata.Store
	leases *blob.LeaseRegistry
	logger *slog.Logger
	cfg    Config
}

// NewManager initializes a Manager with safe defaults.
func NewManager(blobs blob.Store, meta metadata.Store, leases *blob.LeaseRegistry, logger *slog.Logger, cfg Config) *Manager {
	if cfg.GCInterval <= 0 {
		cfg.GCInterval = defaultGCInterval
	}
	if cfg.GCBatchSize <= 0 {
		cfg.GCBatchSize = defaultGCBatchSize
	}
	if cfg.GCDeleteRatePerSec <= 0 {
		cfg.GCDeleteRatePerSec = defaultGCDeleteRatePerSec
	}
	if cfg.OrphanInterval <= 0 {
		cfg.OrphanInterval = defaultOrphanInterval
	}
	if cfg.OrphanMinAge <= 0 {
		cfg.OrphanMinAge = defaultOrphanMinAge
	}
	if cfg.OrphanBatchSize <= 0 {
		cfg.OrphanBatchSize = defaultOrphanBatchSize
	}
	if cfg.JanitorInterval <= 0 {
		cfg.JanitorInterval = defaultJanitorInterval
	}
	if cfg.MultipartMaxAge <= 0 {
		cfg.MultipartMaxAge = defaultMultipartMaxAge
	}
	if cfg.MultipartRetention <= 0 {
		cfg.MultipartRetention = defaultMultipartRetention
	}
	if cfg.GCGrace <= 0 {
		cfg.GCGrace = defaultGCGrace
	}
	if leases == nil {
		leases = blob.NewLeaseRegistry()
	}
	if logger == nil {
		logger = slog.Default()
	}

	return &Manager{
		blobs:  blobs,
		meta:   meta,
		leases: leases,
		logger: logger,
		cfg:    cfg,
	}
}

// StartupCleanup wipes all residual files in /data/tmp/ synchronously on boot before accepting traffic.
func (m *Manager) StartupCleanup(ctx context.Context) error {
	removed, err := m.blobs.CleanupTmp(ctx)
	if err != nil {
		return err
	}
	m.logger.Info("startup tmp cleanup complete", "removed_files", removed)
	return nil
}

// Start launches GC Worker, Orphan Scanner, and Multipart Janitor goroutines and returns a stop function
// that waits until all workers exit cleanly.
func (m *Manager) Start(ctx context.Context) func() {
	workerCtx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup

	wg.Add(3)
	go func() {
		defer wg.Done()
		m.runLoop(workerCtx, "gc_worker", m.cfg.GCInterval, m.RunGCOnce)
	}()
	go func() {
		defer wg.Done()
		m.runLoop(workerCtx, "orphan_scanner", m.cfg.OrphanInterval, m.RunOrphanScanOnce)
	}()
	go func() {
		defer wg.Done()
		m.runLoop(workerCtx, "multipart_janitor", m.cfg.JanitorInterval, m.RunJanitorOnce)
	}()

	return func() {
		cancel()
		wg.Wait()
	}
}

func (m *Manager) runLoop(ctx context.Context, name string, interval time.Duration, fn func(context.Context) error) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := fn(ctx); err != nil && ctx.Err() == nil {
				m.logger.Error("background worker tick failed", "worker", name, "err", err)
			}
		}
	}
}

// RunGCOnce claims up to GCBatchSize expired rows, skips leased blobs, unlinks files with rate limiting,
// and deletes completed entries from gc_queue.
func (m *Manager) RunGCOnce(ctx context.Context) error {
	entries, err := m.meta.ClaimExpiredGC(ctx, m.cfg.GCBatchSize)
	if err != nil {
		return err
	}
	if len(entries) == 0 {
		return nil
	}

	deleteGap := time.Second / time.Duration(m.cfg.GCDeleteRatePerSec)
	deleted := make([]string, 0, len(entries))

	for i, e := range entries {
		if ctx.Err() != nil {
			break
		}
		if m.leases.IsLeased(e.BlobID) {
			continue
		}
		if err := m.blobs.Delete(ctx, e.BlobID); err != nil {
			m.logger.Warn("gc delete blob failed", "blob_id", e.BlobID, "err", err)
			continue
		}
		deleted = append(deleted, e.BlobID)

		if i < len(entries)-1 && deleteGap > 0 {
			select {
			case <-ctx.Done():
			case <-time.After(deleteGap):
			}
		}
	}

	if len(deleted) > 0 {
		if err := m.meta.DeleteGCEntries(ctx, deleted); err != nil {
			return err
		}
		m.logger.Info("gc worker deleted expired blobs", "deleted", len(deleted), "claimed", len(entries))
	}
	return nil
}

// RunOrphanScanOnce walks /data/blobs/, filters blobs older than OrphanMinAge (default 2h) and not leased,
// verifies references in batches via FilterReferencedBlobs, and deletes unreferenced orphans.
func (m *Manager) RunOrphanScanOnce(ctx context.Context) error {
	cutoff := time.Now().Add(-m.cfg.OrphanMinAge)
	batch := make([]string, 0, m.cfg.OrphanBatchSize)
	totalDeleted := 0

	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		referenced, err := m.meta.FilterReferencedBlobs(ctx, batch)
		if err != nil {
			return err
		}
		for _, id := range batch {
			if _, ok := referenced[id]; ok {
				continue
			}
			if m.leases.IsLeased(id) {
				continue
			}
			if err := m.blobs.Delete(ctx, id); err != nil {
				m.logger.Warn("orphan scanner delete failed", "blob_id", id, "err", err)
				continue
			}
			totalDeleted++
		}
		batch = batch[:0]
		return nil
	}

	err := m.blobs.WalkBlobs(ctx, func(bm blob.BlobMeta) error {
		if bm.ModTime.After(cutoff) || m.leases.IsLeased(bm.BlobID) {
			return nil
		}
		batch = append(batch, bm.BlobID)
		if len(batch) >= m.cfg.OrphanBatchSize {
			return flush()
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err := flush(); err != nil {
		return err
	}

	if totalDeleted > 0 {
		if m.cfg.OnOrphanDeleted != nil {
			m.cfg.OnOrphanDeleted(totalDeleted)
		}
		m.logger.Warn("orphan scanner deleted unreferenced blobs", "count", totalDeleted)
	}
	return nil
}

// RunJanitorOnce aborts stale active multipart sessions (> 7d) and prunes old closed sessions (> 24h).
func (m *Manager) RunJanitorOnce(ctx context.Context) error {
	now := time.Now().UTC()
	aborted, err := m.meta.AbortStaleMultipartUploads(ctx, now.Add(-m.cfg.MultipartMaxAge), m.cfg.GCGrace)
	if err != nil {
		return err
	}
	pruned, err := m.meta.PruneClosedMultipartUploads(ctx, now.Add(-m.cfg.MultipartRetention))
	if err != nil {
		return err
	}
	if aborted > 0 || pruned > 0 {
		m.logger.Info("multipart janitor sweep complete", "aborted_stale", aborted, "pruned_closed", pruned)
	}
	return nil
}
