package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/ngntu10/Go-S3-Engine/internal/metadata"
)

// PutObject atomically inserts or overwrites an object using SELECT ... FOR UPDATE +
// INSERT ... ON CONFLICT DO NOTHING (retry on race), cleaning old object_segments and
// enqueuing superseded blobs into gc_queue inside the same transaction.
func (s *Store) PutObject(ctx context.Context, p metadata.PutObjectParams) (metadata.Object, error) {
	tx, err := s.beginTx(ctx)
	if err != nil {
		return metadata.Object{}, err
	}
	defer tx.Rollback(ctx)

	metaJSON, err := marshalUserMeta(p.UserMeta)
	if err != nil {
		return metadata.Object{}, err
	}
	lastMod := p.LastModified.UTC()
	if lastMod.IsZero() {
		lastMod = time.Now().UTC()
	}

	upsertParams := upsertObjectParams{
		BucketID:     p.BucketID,
		Key:          p.Key,
		NewObjectID:  p.ObjectID,
		Size:         p.Size,
		ETag:         p.ETag,
		ContentType:  p.ContentType,
		MetaJSON:     metaJSON,
		LastModified: lastMod,
		Segments:     []metadata.Segment{p.Segment},
		IfNoneMatch:  p.IfNoneMatch,
		GCGrace:      p.GCGrace,
	}
	if err := upsertObjectTx(ctx, tx, upsertParams); err != nil {
		return metadata.Object{}, err
	}

	if err := tx.Commit(ctx); err != nil {
		return metadata.Object{}, mapPGError(err)
	}

	return metadata.Object{
		BucketID:     p.BucketID,
		Key:          p.Key,
		ObjectID:     p.ObjectID,
		Size:         p.Size,
		ETag:         p.ETag,
		ContentType:  p.ContentType,
		UserMeta:     p.UserMeta,
		LastModified: lastMod,
		Segments:     []metadata.Segment{p.Segment},
	}, nil
}

type upsertObjectParams struct {
	BucketID     int64
	Key          string
	NewObjectID  string
	Size         int64
	ETag         string
	ContentType  string
	MetaJSON     []byte
	LastModified time.Time
	Segments     []metadata.Segment
	IfNoneMatch  bool
	GCGrace      time.Duration
}

// upsertObjectTx is shared by PutObject and CompleteMultipartUpload.
func upsertObjectTx(ctx context.Context, tx pgx.Tx, p upsertObjectParams) error {
	for attempt := 0; attempt < 3; attempt++ {
		var oldObjectID string
		err := tx.QueryRow(ctx, `
			SELECT object_id
			FROM objects
			WHERE bucket_id = $1 AND key = $2
			FOR UPDATE
		`, p.BucketID, p.Key).Scan(&oldObjectID)

		if err == nil {
			if p.IfNoneMatch {
				return metadata.ErrPreconditionFailed
			}
			// Clean old segments and enqueue old blobs into gc_queue in the SAME transaction.
			if err := deleteSegmentsToGCTx(ctx, tx, oldObjectID, p.LastModified.Add(p.GCGrace)); err != nil {
				return err
			}
			_, err = tx.Exec(ctx, `
				UPDATE objects
				SET object_id = $3, size = $4, etag = $5, content_type = $6, user_meta = $7, last_modified = $8
				WHERE bucket_id = $1 AND key = $2
			`, p.BucketID, p.Key, p.NewObjectID, p.Size, p.ETag, p.ContentType, p.MetaJSON, p.LastModified)
			if err != nil {
				return mapPGError(err)
			}
			return insertSegmentsTx(ctx, tx, p.NewObjectID, p.Segments)
		}

		if !errors.Is(err, pgx.ErrNoRows) {
			return mapPGError(err)
		}

		// Row did not exist during SELECT FOR UPDATE; insert with ON CONFLICT DO NOTHING.
		tag, err := tx.Exec(ctx, `
			INSERT INTO objects (bucket_id, key, object_id, size, etag, content_type, user_meta, last_modified)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
			ON CONFLICT (bucket_id, key) DO NOTHING
		`, p.BucketID, p.Key, p.NewObjectID, p.Size, p.ETag, p.ContentType, p.MetaJSON, p.LastModified)
		if err != nil {
			return mapPGError(err)
		}
		if tag.RowsAffected() == 1 {
			return insertSegmentsTx(ctx, tx, p.NewObjectID, p.Segments)
		}

		// Lost concurrent insert race.
		if p.IfNoneMatch {
			return metadata.ErrPreconditionFailed
		}
		// Retry loop: row now exists, so next SELECT FOR UPDATE will lock & cleanly overwrite it.
	}
	return fmt.Errorf("%w: exceeded concurrent PutObject retries", metadata.ErrStoreUnavailable)
}

func deleteSegmentsToGCTx(ctx context.Context, tx pgx.Tx, oldObjectID string, notBefore time.Time) error {
	rows, err := tx.Query(ctx, `
		DELETE FROM object_segments
		WHERE object_id = $1
		RETURNING blob_id
	`, oldObjectID)
	if err != nil {
		return mapPGError(err)
	}
	var oldBlobs []string
	for rows.Next() {
		var blobID string
		if err := rows.Scan(&blobID); err != nil {
			rows.Close()
			return mapPGError(err)
		}
		oldBlobs = append(oldBlobs, blobID)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return mapPGError(err)
	}
	return enqueueGCTx(ctx, tx, oldBlobs, notBefore)
}

func insertSegmentsTx(ctx context.Context, tx pgx.Tx, objectID string, segments []metadata.Segment) error {
	for i, seg := range segments {
		seq := seg.Seq
		if seq == 0 && i > 0 {
			seq = i
		}
		_, err := tx.Exec(ctx, `
			INSERT INTO object_segments (object_id, seq, blob_id, length, crc32c)
			VALUES ($1, $2, $3, $4, $5)
		`, objectID, seq, seg.BlobID, seg.Length, int32(seg.CRC32C))
		if err != nil {
			return mapPGError(err)
		}
	}
	return nil
}

// GetObject fetches object metadata along with its ordered segments.
func (s *Store) GetObject(ctx context.Context, bucketID int64, key string) (metadata.Object, error) {
	var obj metadata.Object
	var metaJSON []byte
	var contentType *string

	err := s.pool.QueryRow(ctx, `
		SELECT bucket_id, key, object_id, size, etag, content_type, user_meta, last_modified
		FROM objects
		WHERE bucket_id = $1 AND key = $2
	`, bucketID, key).Scan(
		&obj.BucketID, &obj.Key, &obj.ObjectID, &obj.Size, &obj.ETag,
		&contentType, &metaJSON, &obj.LastModified,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return metadata.Object{}, metadata.ErrObjectNotFound
		}
		return metadata.Object{}, mapPGError(err)
	}
	if contentType != nil {
		obj.ContentType = *contentType
	}
	obj.UserMeta = unmarshalUserMeta(metaJSON)

	rows, err := s.pool.Query(ctx, `
		SELECT object_id, seq, blob_id, length, crc32c
		FROM object_segments
		WHERE object_id = $1
		ORDER BY seq ASC
	`, obj.ObjectID)
	if err != nil {
		return metadata.Object{}, mapPGError(err)
	}
	defer rows.Close()

	for rows.Next() {
		var seg metadata.Segment
		var crcSigned int32
		if err := rows.Scan(&seg.ObjectID, &seg.Seq, &seg.BlobID, &seg.Length, &crcSigned); err != nil {
			return metadata.Object{}, mapPGError(err)
		}
		seg.CRC32C = uint32(crcSigned)
		obj.Segments = append(obj.Segments, seg)
	}
	if err := rows.Err(); err != nil {
		return metadata.Object{}, mapPGError(err)
	}
	return obj, nil
}

// DeleteObject removes the object and its segments, enqueuing blobs to gc_queue.
// Idempotent: returns nil if the object does not exist.
func (s *Store) DeleteObject(ctx context.Context, bucketID int64, key string, gcGrace time.Duration) error {
	tx, err := s.beginTx(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	var oldObjectID string
	err = tx.QueryRow(ctx, `
		SELECT object_id
		FROM objects
		WHERE bucket_id = $1 AND key = $2
		FOR UPDATE
	`, bucketID, key).Scan(&oldObjectID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		return mapPGError(err)
	}

	if err := deleteSegmentsToGCTx(ctx, tx, oldObjectID, time.Now().UTC().Add(gcGrace)); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM objects WHERE bucket_id = $1 AND key = $2`, bucketID, key); err != nil {
		return mapPGError(err)
	}
	return mapPGError(tx.Commit(ctx))
}

// ListObjectsV2 implements B-tree range scan (COLLATE "C") with O(log M) Seek-Jump across CommonPrefixes.
func (s *Store) ListObjectsV2(ctx context.Context, opts metadata.ListObjectsOptions) (metadata.ListObjectsResult, error) {
	maxKeys := opts.MaxKeys
	if maxKeys <= 0 {
		maxKeys = 1000
	}
	if maxKeys > 1000 {
		maxKeys = 1000
	}

	upper, hasUpper := metadata.PrefixUpperBound(opts.Prefix)

	// Determine initial cursor & comparison operator (>= vs >).
	cursor := opts.Prefix
	useGTE := true
	if opts.ResumeKey != "" {
		if opts.ResumeKey > cursor || (opts.ResumeKey == cursor && !opts.ResumeGTE) {
			cursor = opts.ResumeKey
			useGTE = opts.ResumeGTE
		}
	} else if opts.StartAfter != "" && opts.StartAfter >= cursor {
		cursor = opts.StartAfter
		useGTE = false
	}

	var res metadata.ListObjectsResult
	delimStr := ""
	if opts.Delimiter != 0 {
		delimStr = string(opts.Delimiter)
	}

	for len(res.Objects)+len(res.CommonPrefixes) < maxKeys {
		if hasUpper && cursor >= upper {
			break
		}

		need := maxKeys - (len(res.Objects) + len(res.CommonPrefixes))
		batchLimit := need + 1 // +1 lets us detect IsTruncated in the no-jump path

		rows, err := s.queryListBatch(ctx, opts.BucketID, cursor, useGTE, upper, hasUpper, batchLimit)
		if err != nil {
			return metadata.ListObjectsResult{}, err
		}
		if len(rows) == 0 {
			break
		}

		jumped := false
		for i, obj := range rows {
			if len(res.Objects)+len(res.CommonPrefixes) >= maxKeys {
				// There is at least one more row remaining after filling maxKeys.
				res.IsTruncated = true
				res.NextResumeKey = cursor
				res.NextResumeGTE = useGTE
				return res, nil
			}

			if delimStr != "" {
				rest := strings.TrimPrefix(obj.Key, opts.Prefix)
				if idx := strings.Index(rest, delimStr); idx >= 0 {
					commonPrefix := opts.Prefix + rest[:idx+1]
					res.CommonPrefixes = append(res.CommonPrefixes, commonPrefix)

					// Seek-Jump: increment trailing delimiter byte (ASCII 0x01..0x7E -> +1) and seek with >=.
					nextCursor, ok := metadata.PrefixUpperBound(commonPrefix)
					if !ok {
						return res, nil
					}
					cursor = nextCursor
					useGTE = true
					jumped = true
					break
				}
			}

			res.Objects = append(res.Objects, obj)
			cursor = obj.Key
			useGTE = false

			// If we hit the last row of a full batch without jumping, loop to check if more exist.
			if i == len(rows)-1 && len(rows) < batchLimit {
				return res, nil
			}
		}

		// If we just filled maxKeys on a CommonPrefix jump, probe 1 row at cursor (>=) to set IsTruncated accurately.
		if jumped && len(res.Objects)+len(res.CommonPrefixes) >= maxKeys {
			if hasUpper && cursor >= upper {
				break
			}
			probe, err := s.queryListBatch(ctx, opts.BucketID, cursor, true, upper, hasUpper, 1)
			if err != nil {
				return metadata.ListObjectsResult{}, err
			}
			if len(probe) > 0 {
				res.IsTruncated = true
				res.NextResumeKey = cursor
				res.NextResumeGTE = true
			}
			return res, nil
		}
	}

	return res, nil
}

func (s *Store) queryListBatch(
	ctx context.Context,
	bucketID int64,
	cursor string,
	useGTE bool,
	upper string,
	hasUpper bool,
	limit int,
) ([]metadata.Object, error) {
	op := ">"
	if useGTE {
		op = ">="
	}

	var (
		rows pgx.Rows
		err  error
	)
	if hasUpper {
		query := fmt.Sprintf(`
			SELECT bucket_id, key, object_id, size, etag, content_type, last_modified
			FROM objects
			WHERE bucket_id = $1 AND key %s $2 AND key < $3
			ORDER BY key ASC
			LIMIT $4
		`, op)
		rows, err = s.pool.Query(ctx, query, bucketID, cursor, upper, limit)
	} else {
		query := fmt.Sprintf(`
			SELECT bucket_id, key, object_id, size, etag, content_type, last_modified
			FROM objects
			WHERE bucket_id = $1 AND key %s $2
			ORDER BY key ASC
			LIMIT $3
		`, op)
		rows, err = s.pool.Query(ctx, query, bucketID, cursor, limit)
	}
	if err != nil {
		return nil, mapPGError(err)
	}
	defer rows.Close()

	out := make([]metadata.Object, 0, limit)
	for rows.Next() {
		var obj metadata.Object
		var contentType *string
		if err := rows.Scan(&obj.BucketID, &obj.Key, &obj.ObjectID, &obj.Size, &obj.ETag, &contentType, &obj.LastModified); err != nil {
			return nil, mapPGError(err)
		}
		if contentType != nil {
			obj.ContentType = *contentType
		}
		out = append(out, obj)
	}
	return out, mapPGError(rows.Err())
}

func marshalUserMeta(m map[string]string) ([]byte, error) {
	if len(m) == 0 {
		return []byte("{}"), nil
	}
	return json.Marshal(m)
}

func unmarshalUserMeta(raw []byte) map[string]string {
	if len(raw) == 0 {
		return nil
	}
	var m map[string]string
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil
	}
	return m
}
