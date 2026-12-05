package metadata

import (
	"context"
	"errors"
	"time"
)

var (
	ErrBucketNotFound          = errors.New("bucket not found")
	ErrBucketAlreadyExists     = errors.New("bucket already exists")
	ErrBucketAlreadyOwnedByYou = errors.New("bucket already owned by you")
	ErrBucketNotEmpty          = errors.New("bucket not empty")
	ErrAccessDenied            = errors.New("access denied")
	ErrObjectNotFound          = errors.New("object not found")
	ErrPreconditionFailed      = errors.New("precondition failed")
	ErrUploadNotFound          = errors.New("multipart upload not found")
	ErrInvalidPart             = errors.New("invalid part")
	ErrInvalidPartOrder        = errors.New("invalid part order")
	ErrEntityTooSmall          = errors.New("entity too small")
	ErrEntityTooLarge          = errors.New("entity too large")
	ErrStoreUnavailable        = errors.New("metadata store unavailable")
)

type Bucket struct {
	ID        int64
	Name      string
	OwnerKey  string
	CreatedAt time.Time
}

type Segment struct {
	ObjectID string
	Seq      int
	BlobID   string
	Length   int64
	CRC32C   uint32
}

type Object struct {
	BucketID     int64
	Key          string
	ObjectID     string
	Size         int64
	ETag         string
	ContentType  string
	UserMeta     map[string]string
	LastModified time.Time
	Segments     []Segment
}

type PutObjectParams struct {
	BucketID     int64
	Key          string
	ObjectID     string
	Size         int64
	ETag         string
	ContentType  string
	UserMeta     map[string]string
	LastModified time.Time
	Segment      Segment
	IfNoneMatch  bool // true when client sent If-None-Match: *
	GCGrace      time.Duration
}

type ListObjectsOptions struct {
	BucketID   int64
	Prefix     string
	Delimiter  byte // 0 if unset; otherwise single ASCII 0x01..0x7E
	MaxKeys    int
	StartAfter string
	ResumeKey  string
	ResumeGTE  bool // true when resuming after a CommonPrefix (seek with >=)
}

type ListObjectsResult struct {
	Objects        []Object
	CommonPrefixes []string
	IsTruncated    bool
	NextResumeKey  string
	NextResumeGTE  bool
}

type MultipartUpload struct {
	UploadID    string
	BucketID    int64
	Key         string
	Status      string // "active", "completed", "aborted"
	ResultETag  string
	InitiatedAt time.Time
}

type MultipartPart struct {
	UploadID   string
	PartNumber int
	BlobID     string
	Size       int64
	ETag       string
	CRC32C     uint32
}

type CompletePart struct {
	PartNumber int
	ETag       string
}

type CompleteMultipartParams struct {
	UploadID     string
	BucketID     int64
	Key          string
	NewObjectID  string
	ContentType  string
	UserMeta     map[string]string
	Parts        []CompletePart
	MinPartSize  int64 // 5 MiB for all parts except last
	MaxObjectSz  int64
	GCGrace      time.Duration
	CompletedAt  time.Time
}

type GCEntry struct {
	BlobID    string
	NotBefore time.Time
}

// Store defines the pluggable metadata storage boundary.
// Single-node uses PostgreSQL (pgx/v5); HA metadata swaps this interface for Raft.
type Store interface {
	// Buckets
	CreateBucket(ctx context.Context, name, ownerKey string) (Bucket, error)
	GetBucket(ctx context.Context, name string) (Bucket, error)
	ListBuckets(ctx context.Context, ownerKey string) ([]Bucket, error)
	DeleteBucket(ctx context.Context, name, ownerKey string) error

	// Objects
	PutObject(ctx context.Context, params PutObjectParams) (Object, error)
	GetObject(ctx context.Context, bucketID int64, key string) (Object, error)
	DeleteObject(ctx context.Context, bucketID int64, key string, gcGrace time.Duration) error
	ListObjectsV2(ctx context.Context, opts ListObjectsOptions) (ListObjectsResult, error)

	// Multipart Uploads
	CreateMultipartUpload(ctx context.Context, uploadID string, bucketID int64, key string) (MultipartUpload, error)
	UpsertMultipartPart(ctx context.Context, part MultipartPart, gcGrace time.Duration) error
	ListMultipartParts(ctx context.Context, uploadID string, bucketID int64, key string) ([]MultipartPart, error)
	CompleteMultipartUpload(ctx context.Context, params CompleteMultipartParams) (Object, error)
	AbortMultipartUpload(ctx context.Context, uploadID string, bucketID int64, key string, gcGrace time.Duration) error

	// Background Workers
	EnqueueGC(ctx context.Context, blobIDs []string, notBefore time.Time) error
	ClaimExpiredGC(ctx context.Context, limit int) ([]GCEntry, error)
	DeleteGCEntries(ctx context.Context, blobIDs []string) error
	CountGCQueue(ctx context.Context) (depth int64, oldestAge time.Duration, err error)
	FilterReferencedBlobs(ctx context.Context, blobIDs []string) (map[string]struct{}, error)
	AbortStaleMultipartUploads(ctx context.Context, olderThan time.Time, gcGrace time.Duration) (int64, error)
	PruneClosedMultipartUploads(ctx context.Context, olderThan time.Time) (int64, error)
}
