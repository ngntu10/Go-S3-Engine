package blob

import (
	"context"
	"errors"
	"io"
	"time"
)

var (
	// ErrNotFound indicates a blob does not exist on storage.
	ErrNotFound = errors.New("blob not found")
	// ErrInsufficientSpace indicates disk watermark or free space limits were breached (maps to 503 SlowDown).
	ErrInsufficientSpace = errors.New("insufficient disk space")
	// ErrIncompleteBody indicates EOF was reached before ExpectedSize bytes were read (maps to 400 IncompleteBody).
	ErrIncompleteBody = errors.New("incomplete request body")
	// ErrEntityTooLarge indicates the stream exceeded the configured maximum size.
	ErrEntityTooLarge = errors.New("entity too large")
	// ErrBadDigest indicates MD5 verification failed (maps to 400 BadDigest).
	ErrBadDigest = errors.New("content md5 mismatch")
	// ErrContentSHA256Mismatch indicates x-amz-content-sha256 verification failed.
	ErrContentSHA256Mismatch = errors.New("content sha256 mismatch")
	// ErrInvalidBlobID indicates a malformed UUIDv7 blob identifier.
	ErrInvalidBlobID = errors.New("invalid blob id")
	// ErrUnavailable indicates storage nodes cannot satisfy the required quorum (maps to 503 SlowDown).
	ErrUnavailable = errors.New("storage quorum unavailable")
)

// WriteOptions controls streaming validation, deadlines, and size bounds during Put.
type WriteOptions struct {
	// BlobID optionally assigns a deterministic UUIDv7 blob identifier (used by replicated storage nodes and repair).
	// When empty, Store.Put generates a new UUIDv7.
	BlobID string
	// RequestID is used to name the temporary file under tmp/<req-id>.tmp.
	RequestID string
	// ExpectedSize is the exact byte length expected (-1 if unknown, e.g. aws-chunked).
	ExpectedSize int64
	// MaxSize enforces an upper byte limit even when ExpectedSize is -1 (0 means unlimited).
	MaxSize int64
	// ExpectedMD5 is an optional lowercase hex MD5 digest to validate on completion.
	ExpectedMD5 string
	// ExpectedSHA256 is an optional lowercase hex SHA-256 digest to validate on completion.
	ExpectedSHA256 string
	// OnChunkRead is invoked after each non-empty chunk read (e.g., to refresh HTTP read deadlines).
	OnChunkRead func()
}

// WriteResult captures the durable blob identity and computed integrity digests.
type WriteResult struct {
	BlobID    string
	Size      int64
	MD5Hex    string
	MD5Raw    []byte
	SHA256Hex string
	CRC32C    uint32
}

// DiskStats reports filesystem capacity and temporary upload footprint.
type DiskStats struct {
	TotalBytes uint64
	FreeBytes  uint64
	TmpBytes   int64
}

// BlobMeta describes an immutable blob discovered during orphan scanning.
type BlobMeta struct {
	BlobID  string
	Size    int64
	ModTime time.Time
}

// Store defines the pluggable blob storage boundary.
// Single-node uses localfs; distributed replication swaps this interface for gRPC Quorum (N=3, W=2).
type Store interface {
	// Put streams r to durable storage (tmp -> fsync file -> atomic rename -> fsync dir)
	// while computing MD5, SHA-256, and CRC32C in a single pass using pooled 64 KiB buffers.
	Put(ctx context.Context, r io.Reader, opts WriteOptions) (WriteResult, error)

	// Open opens an immutable blob for streaming reads.
	Open(ctx context.Context, blobID string) (io.ReadCloser, error)

	// Delete removes a blob. Missing blobs (ENOENT) must be treated as success (idempotent).
	Delete(ctx context.Context, blobID string) error

	// DiskUsage returns current filesystem space and temp directory byte usage.
	DiskUsage(ctx context.Context) (DiskStats, error)

	// CheckWatermark verifies free space >= minFreePercent and >= 2 * incomingSize before body reads.
	CheckWatermark(ctx context.Context, incomingSize int64) error

	// CleanupTmp removes all residual files in tmp/ on server startup.
	CleanupTmp(ctx context.Context) (int, error)

	// WalkBlobs iterates over all committed blobs on disk for orphan scanning.
	WalkBlobs(ctx context.Context, fn func(BlobMeta) error) error
}

// RangeOpener is an optional extension implemented by stores that can seek server-side
// (e.g., localfs or gRPC storage nodes) to avoid transferring skipped prefix bytes over the network.
type RangeOpener interface {
	OpenRange(ctx context.Context, blobID string, offset, length int64) (io.ReadCloser, error)
}
