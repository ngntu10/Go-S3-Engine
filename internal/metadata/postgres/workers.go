package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/ngntu10/Go-S3-Engine/internal/metadata"
)

func enqueueGCTx(ctx context.Context, tx pgx.Tx, blobIDs []string, notBefore time.Time) error {
	if len(blobIDs) == 0 {
		return nil
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO gc_queue (blob_id, not_before)
		SELECT unnest($1::uuid[]), $2
		ON CONFLICT (blob_id) DO NOTHING
	`, blobIDs, notBefore.UTC())
	return mapPGError(err)
}

// EnqueueGC adds unreferenced blobs (e.g. failed If-None-Match or rejected UploadPart) to gc_queue.
func (s *Store) EnqueueGC(ctx context.Context, blobIDs []string, notBefore time.Time) error {
	if len(blobIDs) == 0 {
		return nil
	}
	_, err := s.pool.Exec(ctx, `
		INSERT INTO gc_queue (blob_id, not_before)
		SELECT unnest($1::uuid[]), $2
		ON CONFLICT (blob_id) DO NOTHING
	`, blobIDs, notBefore.UTC())
	return mapPGError(err)
}

// ClaimExpiredGC fetches up to limit expired rows using FOR UPDATE SKIP LOCKED.
func (s *Store) ClaimExpiredGC(ctx context.Context, limit int) ([]metadata.GCEntry, error) {
	if limit <= 0 {
		limit = 500
	}
	rows, err := s.pool.Query(ctx, `
		SELECT blob_id, not_before
		FROM gc_queue
		WHERE not_before <= now()
		ORDER BY not_before ASC
		LIMIT $1
		FOR UPDATE SKIP LOCKED
	`, limit)
	if err != nil {
		return nil, mapPGError(err)
	}
	defer rows.Close()

	var out []metadata.GCEntry
	for rows.Next() {
		var e metadata.GCEntry
		if err := rows.Scan(&e.BlobID, &e.NotBefore); err != nil {
			return nil, mapPGError(err)
		}
		out = append(out, e)
	}
	return out, mapPGError(rows.Err())
}

// DeleteGCEntries deletes successfully unlinked blobs from gc_queue.
func (s *Store) DeleteGCEntries(ctx context.Context, blobIDs []string) error {
	if len(blobIDs) == 0 {
		return nil
	}
	_, err := s.pool.Exec(ctx, `DELETE FROM gc_queue WHERE blob_id = ANY($1::uuid[])`, blobIDs)
	return mapPGError(err)
}

// CountGCQueue returns current gc_queue depth and age of the oldest entry for Prometheus metrics.
func (s *Store) CountGCQueue(ctx context.Context) (int64, time.Duration, error) {
	var depth int64
	var oldest *time.Time
	err := s.pool.QueryRow(ctx, `SELECT count(*), min(not_before) FROM gc_queue`).Scan(&depth, &oldest)
	if err != nil {
		return 0, 0, mapPGError(err)
	}
	if oldest == nil {
		return depth, 0, nil
	}
	age := time.Since(*oldest)
	if age < 0 {
		age = 0
	}
	return depth, age, nil
}

// FilterReferencedBlobs returns the subset of blobIDs still referenced in object_segments or multipart_parts.
// Uses idx_object_segments_blob_id and idx_multipart_parts_blob_id (no seq scans).
func (s *Store) FilterReferencedBlobs(ctx context.Context, blobIDs []string) (map[string]struct{}, error) {
	ref := make(map[string]struct{})
	if len(blobIDs) == 0 {
		return ref, nil
	}
	rows, err := s.pool.Query(ctx, `
		SELECT blob_id FROM object_segments WHERE blob_id = ANY($1::uuid[])
		UNION
		SELECT blob_id FROM multipart_parts WHERE blob_id = ANY($1::uuid[])
	`, blobIDs)
	if err != nil {
		return nil, mapPGError(err)
	}
	defer rows.Close()

	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, mapPGError(err)
		}
		ref[id] = struct{}{}
	}
	return ref, mapPGError(rows.Err())
}

// AbortStaleMultipartUploads aborts active uploads initiated before olderThan, moving their part blobs to gc_queue.
func (s *Store) AbortStaleMultipartUploads(ctx context.Context, olderThan time.Time, gcGrace time.Duration) (int64, error) {
	tx, err := s.beginTx(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)

	rows, err := tx.Query(ctx, `
		SELECT upload_id
		FROM multipart_upload_sessions
		WHERE status = 'active' AND initiated_at < $1
		FOR UPDATE SKIP LOCKED
	`, olderThan.UTC())
	if err != nil {
		return 0, mapPGError(err)
	}
	var uploadIDs []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return 0, mapPGError(err)
		}
		uploadIDs = append(uploadIDs, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, mapPGError(err)
	}
	if len(uploadIDs) == 0 {
		return 0, nil
	}

	partRows, err := tx.Query(ctx, `
		DELETE FROM multipart_parts
		WHERE upload_id = ANY($1::uuid[])
		RETURNING blob_id
	`, uploadIDs)
	if err != nil {
		return 0, mapPGError(err)
	}
	var blobs []string
	for partRows.Next() {
		var id string
		if err := partRows.Scan(&id); err != nil {
			partRows.Close()
			return 0, mapPGError(err)
		}
		blobs = append(blobs, id)
	}
	partRows.Close()
	if err := partRows.Err(); err != nil {
		return 0, mapPGError(err)
	}

	if err := enqueueGCTx(ctx, tx, blobs, time.Now().UTC().Add(gcGrace)); err != nil {
		return 0, err
	}

	tag, err := tx.Exec(ctx, `
		UPDATE multipart_upload_sessions
		SET status = 'aborted'
		WHERE upload_id = ANY($1::uuid[])
	`, uploadIDs)
	if err != nil {
		return 0, mapPGError(err)
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, mapPGError(err)
	}
	return tag.RowsAffected(), nil
}

// PruneClosedMultipartUploads deletes historical completed/aborted rows older than olderThan to prevent table bloat.
func (s *Store) PruneClosedMultipartUploads(ctx context.Context, olderThan time.Time) (int64, error) {
	tag, err := s.pool.Exec(ctx, `
		DELETE FROM multipart_upload_sessions
		WHERE status IN ('completed', 'aborted') AND initiated_at < $1
	`, olderThan.UTC())
	if err != nil {
		return 0, mapPGError(err)
	}
	return tag.RowsAffected(), nil
}
