package postgres

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/ngntu10/Go-S3-Engine/internal/metadata"
)

// CreateMultipartUpload inserts a new active multipart upload session.
func (s *Store) CreateMultipartUpload(ctx context.Context, uploadID string, bucketID int64, key string) (metadata.MultipartUpload, error) {
	var u metadata.MultipartUpload
	err := s.pool.QueryRow(ctx, `
		INSERT INTO multipart_upload_sessions (upload_id, bucket_id, key, status)
		VALUES ($1, $2, $3, 'active')
		RETURNING upload_id, bucket_id, key, status, initiated_at
	`, uploadID, bucketID, key).Scan(&u.UploadID, &u.BucketID, &u.Key, &u.Status, &u.InitiatedAt)
	if err != nil {
		return metadata.MultipartUpload{}, mapPGError(err)
	}
	return u, nil
}

// UpsertMultipartPart locks the upload row FOR SHARE (allowing concurrent part uploads while
// serializing against Complete/Abort) and records or replaces a part, enqueuing any replaced blob to gc_queue.
func (s *Store) UpsertMultipartPart(ctx context.Context, part metadata.MultipartPart, gcGrace time.Duration) error {
	tx, err := s.beginTx(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	var status string
	err = tx.QueryRow(ctx, `
		SELECT status
		FROM multipart_upload_sessions
		WHERE upload_id = $1
		FOR SHARE
	`, part.UploadID).Scan(&status)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return metadata.ErrUploadNotFound
		}
		return mapPGError(err)
	}
	if status != "active" {
		return metadata.ErrUploadNotFound
	}

	// Check if replacing an existing part_number so its old blob is enqueued to gc_queue.
	var oldBlobID string
	err = tx.QueryRow(ctx, `
		SELECT blob_id
		FROM multipart_parts
		WHERE upload_id = $1 AND part_number = $2
		FOR UPDATE
	`, part.UploadID, part.PartNumber).Scan(&oldBlobID)
	if err == nil && oldBlobID != "" {
		if err := enqueueGCTx(ctx, tx, []string{oldBlobID}, time.Now().UTC().Add(gcGrace)); err != nil {
			return err
		}
	} else if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return mapPGError(err)
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO multipart_parts (upload_id, part_number, blob_id, size, etag, crc32c)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (upload_id, part_number)
		DO UPDATE SET blob_id = EXCLUDED.blob_id, size = EXCLUDED.size, etag = EXCLUDED.etag, crc32c = EXCLUDED.crc32c
	`, part.UploadID, part.PartNumber, part.BlobID, part.Size, part.ETag, int32(part.CRC32C))
	if err != nil {
		return mapPGError(err)
	}

	return mapPGError(tx.Commit(ctx))
}

// ListMultipartParts returns uploaded parts ordered by part_number for an active upload.
func (s *Store) ListMultipartParts(ctx context.Context, uploadID string, bucketID int64, key string) ([]metadata.MultipartPart, error) {
	var status string
	err := s.pool.QueryRow(ctx, `
		SELECT status
		FROM multipart_upload_sessions
		WHERE upload_id = $1 AND bucket_id = $2 AND key = $3
	`, uploadID, bucketID, key).Scan(&status)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, metadata.ErrUploadNotFound
		}
		return nil, mapPGError(err)
	}
	if status != "active" {
		return nil, metadata.ErrUploadNotFound
	}

	rows, err := s.pool.Query(ctx, `
		SELECT upload_id, part_number, blob_id, size, etag, crc32c
		FROM multipart_parts
		WHERE upload_id = $1
		ORDER BY part_number ASC
	`, uploadID)
	if err != nil {
		return nil, mapPGError(err)
	}
	defer rows.Close()

	var parts []metadata.MultipartPart
	for rows.Next() {
		var p metadata.MultipartPart
		var crcSigned int32
		if err := rows.Scan(&p.UploadID, &p.PartNumber, &p.BlobID, &p.Size, &p.ETag, &crcSigned); err != nil {
			return nil, mapPGError(err)
		}
		p.CRC32C = uint32(crcSigned)
		parts = append(parts, p)
	}
	return parts, mapPGError(rows.Err())
}

// CompleteMultipartUpload locks the upload FOR UPDATE, supports idempotent retries via result_etag,
// validates all requested parts, and performs zero-copy segment assembly into object_segments.
func (s *Store) CompleteMultipartUpload(ctx context.Context, p metadata.CompleteMultipartParams) (metadata.Object, error) {
	tx, err := s.beginTx(ctx)
	if err != nil {
		return metadata.Object{}, err
	}
	defer tx.Rollback(ctx)

	var status string
	var resultETag *string
	err = tx.QueryRow(ctx, `
		SELECT status, result_etag
		FROM multipart_upload_sessions
		WHERE upload_id = $1 AND bucket_id = $2 AND key = $3
		FOR UPDATE
	`, p.UploadID, p.BucketID, p.Key).Scan(&status, &resultETag)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return metadata.Object{}, metadata.ErrUploadNotFound
		}
		return metadata.Object{}, mapPGError(err)
	}

	// Idempotent retry: return stored result_etag if already completed.
	if status == "completed" && resultETag != nil {
		return metadata.Object{
			BucketID: p.BucketID,
			Key:      p.Key,
			ETag:     *resultETag,
		}, nil
	}
	if status != "active" {
		return metadata.Object{}, metadata.ErrUploadNotFound
	}

	if len(p.Parts) == 0 {
		return metadata.Object{}, metadata.ErrInvalidPart
	}

	// Load all uploaded parts for this upload.
	rows, err := tx.Query(ctx, `
		SELECT part_number, blob_id, size, etag, crc32c
		FROM multipart_parts
		WHERE upload_id = $1
		ORDER BY part_number ASC
	`, p.UploadID)
	if err != nil {
		return metadata.Object{}, mapPGError(err)
	}
	uploaded := make(map[int]metadata.MultipartPart)
	for rows.Next() {
		var mp metadata.MultipartPart
		var crcSigned int32
		if err := rows.Scan(&mp.PartNumber, &mp.BlobID, &mp.Size, &mp.ETag, &crcSigned); err != nil {
			rows.Close()
			return metadata.Object{}, mapPGError(err)
		}
		mp.CRC32C = uint32(crcSigned)
		uploaded[mp.PartNumber] = mp
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return metadata.Object{}, mapPGError(err)
	}

	// Validate ascending order, ETag match, min part size (except last), and max object size.
	usedParts := make(map[int]struct{}, len(p.Parts))
	segments := make([]metadata.Segment, 0, len(p.Parts))
	etagHasher := md5.New()

	var totalSize int64
	prevPartNum := 0
	for i, reqPart := range p.Parts {
		if reqPart.PartNumber <= prevPartNum {
			return metadata.Object{}, metadata.ErrInvalidPartOrder
		}
		prevPartNum = reqPart.PartNumber

		mp, ok := uploaded[reqPart.PartNumber]
		if !ok {
			return metadata.Object{}, metadata.ErrInvalidPart
		}
		reqETag := strings.Trim(reqPart.ETag, `"`)
		storedETag := strings.Trim(mp.ETag, `"`)
		if !strings.EqualFold(reqETag, storedETag) {
			return metadata.Object{}, metadata.ErrInvalidPart
		}

		isLast := i == len(p.Parts)-1
		if !isLast && p.MinPartSize > 0 && mp.Size < p.MinPartSize {
			return metadata.Object{}, metadata.ErrEntityTooSmall
		}

		totalSize += mp.Size
		if p.MaxObjectSz > 0 && totalSize > p.MaxObjectSz {
			return metadata.Object{}, metadata.ErrEntityTooLarge
		}

		rawMD5, err := hex.DecodeString(storedETag)
		if err != nil {
			return metadata.Object{}, metadata.ErrInvalidPart
		}
		_, _ = etagHasher.Write(rawMD5)

		usedParts[reqPart.PartNumber] = struct{}{}
		segments = append(segments, metadata.Segment{
			ObjectID: p.NewObjectID,
			Seq:      i,
			BlobID:   mp.BlobID,
			Length:   mp.Size,
			CRC32C:   mp.CRC32C,
		})
	}

	finalETag := fmt.Sprintf("%s-%d", hex.EncodeToString(etagHasher.Sum(nil)), len(p.Parts))
	completedAt := p.CompletedAt.UTC()
	if completedAt.IsZero() {
		completedAt = time.Now().UTC()
	}

	metaJSON, err := marshalUserMeta(p.UserMeta)
	if err != nil {
		return metadata.Object{}, err
	}

	// Zero-copy assembly into objects & object_segments (cleaning any overwritten object's segments to gc_queue).
	upsertParams := upsertObjectParams{
		BucketID:     p.BucketID,
		Key:          p.Key,
		NewObjectID:  p.NewObjectID,
		Size:         totalSize,
		ETag:         finalETag,
		ContentType:  p.ContentType,
		MetaJSON:     metaJSON,
		LastModified: completedAt,
		Segments:     segments,
		IfNoneMatch:  false,
		GCGrace:      p.GCGrace,
	}
	if err := upsertObjectTx(ctx, tx, upsertParams); err != nil {
		return metadata.Object{}, err
	}

	// Enqueue any unreferenced parts (uploaded but omitted from Complete request) to gc_queue.
	var unusedBlobs []string
	for partNum, mp := range uploaded {
		if _, used := usedParts[partNum]; !used {
			unusedBlobs = append(unusedBlobs, mp.BlobID)
		}
	}
	if err := enqueueGCTx(ctx, tx, unusedBlobs, completedAt.Add(p.GCGrace)); err != nil {
		return metadata.Object{}, err
	}

	if _, err := tx.Exec(ctx, `DELETE FROM multipart_parts WHERE upload_id = $1`, p.UploadID); err != nil {
		return metadata.Object{}, mapPGError(err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE multipart_upload_sessions
		SET status = 'completed', result_etag = $2
		WHERE upload_id = $1
	`, p.UploadID, finalETag); err != nil {
		return metadata.Object{}, mapPGError(err)
	}

	if err := tx.Commit(ctx); err != nil {
		return metadata.Object{}, mapPGError(err)
	}

	return metadata.Object{
		BucketID:     p.BucketID,
		Key:          p.Key,
		ObjectID:     p.NewObjectID,
		Size:         totalSize,
		ETag:         finalETag,
		ContentType:  p.ContentType,
		UserMeta:     p.UserMeta,
		LastModified: completedAt,
		Segments:     segments,
	}, nil
}

// AbortMultipartUpload locks the upload FOR UPDATE, marks it aborted, and moves all part blobs to gc_queue.
func (s *Store) AbortMultipartUpload(ctx context.Context, uploadID string, bucketID int64, key string, gcGrace time.Duration) error {
	tx, err := s.beginTx(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	var status string
	err = tx.QueryRow(ctx, `
		SELECT status
		FROM multipart_upload_sessions
		WHERE upload_id = $1 AND bucket_id = $2 AND key = $3
		FOR UPDATE
	`, uploadID, bucketID, key).Scan(&status)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return metadata.ErrUploadNotFound
		}
		return mapPGError(err)
	}
	if status != "active" {
		return metadata.ErrUploadNotFound
	}

	rows, err := tx.Query(ctx, `
		DELETE FROM multipart_parts
		WHERE upload_id = $1
		RETURNING blob_id
	`, uploadID)
	if err != nil {
		return mapPGError(err)
	}
	var blobs []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return mapPGError(err)
		}
		blobs = append(blobs, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return mapPGError(err)
	}

	if err := enqueueGCTx(ctx, tx, blobs, time.Now().UTC().Add(gcGrace)); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE multipart_upload_sessions SET status = 'aborted' WHERE upload_id = $1`, uploadID); err != nil {
		return mapPGError(err)
	}
	return mapPGError(tx.Commit(ctx))
}
