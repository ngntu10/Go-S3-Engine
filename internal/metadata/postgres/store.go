package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ngntu10/Go-S3-Engine/internal/metadata"
)

// Compile-time assertion that *Store satisfies metadata.Store.
var _ metadata.Store = (*Store)(nil)

// Config controls pgxpool sizing and backpressure acquire timeouts.
type Config struct {
	DatabaseURL    string
	MaxConns       int32         // default 32
	MinConns       int32         // default 4
	AcquireTimeout time.Duration // default 3s (maps to 503 SlowDown on overload)
}

// Store implements metadata.Store backed by PostgreSQL using jackc/pgx/v5.
type Store struct {
	pool           *pgxpool.Pool
	acquireTimeout time.Duration
}

// New connects to PostgreSQL with bounded pool limits and verifies connectivity.
func New(ctx context.Context, cfg Config) (*Store, error) {
	if cfg.DatabaseURL == "" {
		return nil, errors.New("postgres: DatabaseURL is required")
	}
	poolCfg, err := pgxpool.ParseConfig(cfg.DatabaseURL)
	if err != nil {
		return nil, fmt.Errorf("postgres: parse config: %w", err)
	}
	if cfg.MaxConns > 0 {
		poolCfg.MaxConns = cfg.MaxConns
	} else {
		poolCfg.MaxConns = 32
	}
	if cfg.MinConns > 0 {
		poolCfg.MinConns = cfg.MinConns
	} else {
		poolCfg.MinConns = 4
	}
	acquireTimeout := cfg.AcquireTimeout
	if acquireTimeout <= 0 {
		acquireTimeout = 3 * time.Second
	}

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, fmt.Errorf("postgres: create pool: %w", err)
	}

	pingCtx, cancel := context.WithTimeout(ctx, acquireTimeout)
	defer cancel()
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres: ping failed: %w", err)
	}

	return &Store{
		pool:           pool,
		acquireTimeout: acquireTimeout,
	}, nil
}

// Close shuts down the underlying pgxpool.
func (s *Store) Close() {
	s.pool.Close()
}

// Pool exposes the underlying pgxpool for Prometheus pool gauges.
func (s *Store) Pool() *pgxpool.Pool {
	return s.pool
}

func (s *Store) beginTx(ctx context.Context) (pgx.Tx, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return nil, mapPGError(err)
	}
	return tx, nil
}

// CreateBucket inserts a new bucket owned by ownerKey.
func (s *Store) CreateBucket(ctx context.Context, name, ownerKey string) (metadata.Bucket, error) {
	var b metadata.Bucket
	err := s.pool.QueryRow(ctx, `
		INSERT INTO buckets (name, owner_key)
		VALUES ($1, $2)
		RETURNING id, name, owner_key, created_at
	`, name, ownerKey).Scan(&b.ID, &b.Name, &b.OwnerKey, &b.CreatedAt)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			existing, getErr := s.GetBucket(ctx, name)
			if getErr == nil && existing.OwnerKey == ownerKey {
				return metadata.Bucket{}, metadata.ErrBucketAlreadyOwnedByYou
			}
			return metadata.Bucket{}, metadata.ErrBucketAlreadyExists
		}
		return metadata.Bucket{}, mapPGError(err)
	}
	return b, nil
}

// GetBucket retrieves bucket metadata by name.
func (s *Store) GetBucket(ctx context.Context, name string) (metadata.Bucket, error) {
	var b metadata.Bucket
	err := s.pool.QueryRow(ctx, `
		SELECT id, name, owner_key, created_at
		FROM buckets
		WHERE name = $1
	`, name).Scan(&b.ID, &b.Name, &b.OwnerKey, &b.CreatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return metadata.Bucket{}, metadata.ErrBucketNotFound
		}
		return metadata.Bucket{}, mapPGError(err)
	}
	return b, nil
}

// ListBuckets returns all buckets owned by ownerKey ordered alphabetically by name.
func (s *Store) ListBuckets(ctx context.Context, ownerKey string) ([]metadata.Bucket, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, name, owner_key, created_at
		FROM buckets
		WHERE owner_key = $1
		ORDER BY name ASC
	`, ownerKey)
	if err != nil {
		return nil, mapPGError(err)
	}
	defer rows.Close()

	var out []metadata.Bucket
	for rows.Next() {
		var b metadata.Bucket
		if err := rows.Scan(&b.ID, &b.Name, &b.OwnerKey, &b.CreatedAt); err != nil {
			return nil, mapPGError(err)
		}
		out = append(out, b)
	}
	return out, mapPGError(rows.Err())
}

// DeleteBucket locks the bucket row FOR UPDATE, verifies ownership, ensures zero objects and zero
// active multipart uploads, then deletes the bucket (ON DELETE CASCADE cleans closed upload history).
func (s *Store) DeleteBucket(ctx context.Context, name, ownerKey string) error {
	tx, err := s.beginTx(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	var bucketID int64
	var actualOwner string
	err = tx.QueryRow(ctx, `
		SELECT id, owner_key
		FROM buckets
		WHERE name = $1
		FOR UPDATE
	`, name).Scan(&bucketID, &actualOwner)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return metadata.ErrBucketNotFound
		}
		return mapPGError(err)
	}
	if actualOwner != ownerKey {
		return metadata.ErrAccessDenied
	}

	var hasObjects bool
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM objects WHERE bucket_id = $1 LIMIT 1)
	`, bucketID).Scan(&hasObjects); err != nil {
		return mapPGError(err)
	}
	if hasObjects {
		return metadata.ErrBucketNotEmpty
	}

	var hasActiveUploads bool
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM multipart_upload_sessions
			WHERE bucket_id = $1 AND status = 'active'
			LIMIT 1
		)
	`, bucketID).Scan(&hasActiveUploads); err != nil {
		return mapPGError(err)
	}
	if hasActiveUploads {
		return metadata.ErrBucketNotEmpty
	}

	if _, err := tx.Exec(ctx, `DELETE FROM buckets WHERE id = $1`, bucketID); err != nil {
		return mapPGError(err)
	}
	return mapPGError(tx.Commit(ctx))
}

func mapPGError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return fmt.Errorf("%w: %v", metadata.ErrStoreUnavailable, err)
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		// Class 08 (connection exception), 53 (insufficient resources), 57 (operator intervention) -> 503 SlowDown
		if len(pgErr.Code) >= 2 {
			class := pgErr.Code[:2]
			if class == "08" || class == "53" || class == "57" {
				return fmt.Errorf("%w: pg %s: %s", metadata.ErrStoreUnavailable, pgErr.Code, pgErr.Message)
			}
		}
	}
	return err
}
