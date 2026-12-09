package service

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/ngntu10/Go-S3-Engine/internal/blob"
	"github.com/ngntu10/Go-S3-Engine/internal/metadata"
)

const (
	DefaultMaxPutSize           int64 = 5 * 1024 * 1024 * 1024  // 5 GiB
	DefaultMaxObjectSize        int64 = 50 * 1024 * 1024 * 1024 // 50 GiB
	DefaultMinPartSize          int64 = 5 * 1024 * 1024         // 5 MiB
	DefaultMaxConcurrentUploads int   = 128
	DefaultGCGrace                    = 15 * time.Minute
)

// Config controls size bounds, backpressure limits, GC grace window, and pagination signing.
type Config struct {
	MaxPutSize           int64
	MaxObjectSize        int64
	MinPartSize          int64
	MaxConcurrentUploads int
	GCGrace              time.Duration
	TokenHMACKey         []byte
}

// ObjectService orchestrates S3 operations while strictly enforcing:
//   - Pre-body auth/ownership/watermark/concurrency admission guards (Expect: 100-continue).
//   - Strict write order: (1) BlobStore.Put -> (2) MetadataStore.Commit.
//   - Active-reader leases & lazy CRC32C streaming on GET.
type ObjectService struct {
	blobs     blob.Store
	meta      metadata.Store
	leases    *blob.LeaseRegistry
	cfg       Config
	uploadSem chan struct{}
}

// New constructs an ObjectService wired to pluggable blob and metadata stores.
func New(blobs blob.Store, meta metadata.Store, leases *blob.LeaseRegistry, cfg Config) *ObjectService {
	if cfg.MaxPutSize <= 0 {
		cfg.MaxPutSize = DefaultMaxPutSize
	}
	if cfg.MaxObjectSize <= 0 {
		cfg.MaxObjectSize = DefaultMaxObjectSize
	}
	if cfg.MinPartSize <= 0 {
		cfg.MinPartSize = DefaultMinPartSize
	}
	if cfg.MaxConcurrentUploads <= 0 {
		cfg.MaxConcurrentUploads = DefaultMaxConcurrentUploads
	}
	if cfg.GCGrace <= 0 {
		cfg.GCGrace = DefaultGCGrace
	}
	if leases == nil {
		leases = blob.NewLeaseRegistry()
	}

	return &ObjectService{
		blobs:     blobs,
		meta:      meta,
		leases:    leases,
		cfg:       cfg,
		uploadSem: make(chan struct{}, cfg.MaxConcurrentUploads),
	}
}

func (s *ObjectService) acquireUploadSlot() (func(), error) {
	select {
	case s.uploadSem <- struct{}{}:
		return func() { <-s.uploadSem }, nil
	default:
		return nil, ErrSlowDown
	}
}

func (s *ObjectService) requireOwnedBucket(ctx context.Context, bucketName, callerKey string) (metadata.Bucket, error) {
	if err := ValidateBucketName(bucketName); err != nil {
		return metadata.Bucket{}, err
	}
	b, err := s.meta.GetBucket(ctx, bucketName)
	if err != nil {
		return metadata.Bucket{}, err
	}
	if b.OwnerKey != callerKey {
		return metadata.Bucket{}, metadata.ErrAccessDenied
	}
	return b, nil
}

// --- Bucket Operations ---

func (s *ObjectService) ListBuckets(ctx context.Context, callerKey string) ([]metadata.Bucket, error) {
	return s.meta.ListBuckets(ctx, callerKey)
}

func (s *ObjectService) CreateBucket(ctx context.Context, callerKey, bucketName string) (metadata.Bucket, error) {
	if err := ValidateBucketName(bucketName); err != nil {
		return metadata.Bucket{}, err
	}
	return s.meta.CreateBucket(ctx, bucketName, callerKey)
}

func (s *ObjectService) HeadBucket(ctx context.Context, callerKey, bucketName string) (metadata.Bucket, error) {
	return s.requireOwnedBucket(ctx, bucketName, callerKey)
}

func (s *ObjectService) DeleteBucket(ctx context.Context, callerKey, bucketName string) error {
	if err := ValidateBucketName(bucketName); err != nil {
		return err
	}
	return s.meta.DeleteBucket(ctx, bucketName, callerKey)
}

// --- Object Operations ---

type PutObjectInput struct {
	CallerKey      string
	Bucket         string
	Key            string
	RequestID      string
	Body           io.Reader
	ExpectedSize   int64 // -1 if unknown (e.g. aws-chunked)
	ExpectedMD5    string
	ExpectedSHA256 string
	ContentType    string
	UserMeta       map[string]string
	IfNoneMatch    bool // If-None-Match: *
	OnChunkRead    func()
}

// PutObject executes all pre-body checks, writes & fsyncs blob (1), then commits metadata (2).
func (s *ObjectService) PutObject(ctx context.Context, in PutObjectInput) (metadata.Object, error) {
	if err := ValidateObjectKey(in.Key); err != nil {
		return metadata.Object{}, err
	}
	if in.ExpectedSize > s.cfg.MaxPutSize {
		return metadata.Object{}, blob.ErrEntityTooLarge
	}

	b, err := s.requireOwnedBucket(ctx, in.Bucket, in.CallerKey)
	if err != nil {
		return metadata.Object{}, err
	}

	releaseSlot, err := s.acquireUploadSlot()
	if err != nil {
		return metadata.Object{}, err
	}
	defer releaseSlot()

	if err := s.blobs.CheckWatermark(ctx, in.ExpectedSize); err != nil {
		if errors.Is(err, blob.ErrInsufficientSpace) {
			return metadata.Object{}, ErrSlowDown
		}
		return metadata.Object{}, err
	}

	// Step (1): Stream & fsync blob to durable storage BEFORE touching metadata DB.
	writeOpts := blob.WriteOptions{
		RequestID:      in.RequestID,
		ExpectedSize:   in.ExpectedSize,
		MaxSize:        s.cfg.MaxPutSize,
		ExpectedMD5:    in.ExpectedMD5,
		ExpectedSHA256: in.ExpectedSHA256,
		OnChunkRead:    in.OnChunkRead,
	}
	writeRes, err := s.blobs.Put(ctx, in.Body, writeOpts)
	if err != nil {
		if errors.Is(err, blob.ErrInsufficientSpace) {
			return metadata.Object{}, ErrSlowDown
		}
		return metadata.Object{}, err
	}

	// Step (2): Commit metadata in PostgreSQL.
	objectID, err := blob.NewUUIDv7()
	if err != nil {
		_ = s.meta.EnqueueGC(ctx, []string{writeRes.BlobID}, time.Now().UTC())
		return metadata.Object{}, err
	}

	contentType := in.ContentType
	if contentType == "" {
		contentType = "application/octet-stream"
	}

	putParams := metadata.PutObjectParams{
		BucketID:     b.ID,
		Key:          in.Key,
		ObjectID:     objectID,
		Size:         writeRes.Size,
		ETag:         writeRes.MD5Hex,
		ContentType:  contentType,
		UserMeta:     in.UserMeta,
		LastModified: time.Now().UTC(),
		Segment: metadata.Segment{
			ObjectID: objectID,
			Seq:      0,
			BlobID:   writeRes.BlobID,
			Length:   writeRes.Size,
			CRC32C:   writeRes.CRC32C,
		},
		IfNoneMatch: in.IfNoneMatch,
		GCGrace:     s.cfg.GCGrace,
	}
	obj, err := s.meta.PutObject(ctx, putParams)
	if err != nil {
		// Blob was never referenced by any reader -> enqueue immediately (notBefore=now) for GC worker.
		if !errors.Is(err, metadata.ErrStoreUnavailable) {
			_ = s.meta.EnqueueGC(ctx, []string{writeRes.BlobID}, time.Now().UTC())
		}
		return metadata.Object{}, err
	}
	return obj, nil
}

type GetObjectInput struct {
	CallerKey    string
	Bucket       string
	Key          string
	RangeHeader  string
	Conditionals Conditionals
}

type GetObjectResult struct {
	Object    metadata.Object
	Range     ByteRange
	IsPartial bool
	streamFn  func(ctx context.Context, w io.Writer) (int64, error)
}

// Stream writes the requested object bytes to w using lazy FD open, active-reader lease,
// pooled 64 KiB buffers, and hold-last-chunk CRC32C verification (for full-object GET).
func (r *GetObjectResult) Stream(ctx context.Context, w io.Writer) (int64, error) {
	if r.streamFn == nil {
		return 0, nil
	}
	return r.streamFn(ctx, w)
}

func (s *ObjectService) HeadObject(ctx context.Context, in GetObjectInput) (metadata.Object, error) {
	if err := ValidateObjectKey(in.Key); err != nil {
		return metadata.Object{}, err
	}
	b, err := s.requireOwnedBucket(ctx, in.Bucket, in.CallerKey)
	if err != nil {
		return metadata.Object{}, err
	}
	obj, err := s.meta.GetObject(ctx, b.ID, in.Key)
	if err != nil {
		return metadata.Object{}, err
	}
	if err := EvaluateConditionals(obj, in.Conditionals); err != nil {
		return metadata.Object{}, err
	}
	return obj, nil
}

func (s *ObjectService) GetObject(ctx context.Context, in GetObjectInput) (GetObjectResult, error) {
	obj, err := s.HeadObject(ctx, in)
	if err != nil {
		return GetObjectResult{}, err
	}

	var br ByteRange
	isPartial := false
	if in.RangeHeader != "" {
		br, err = ParseSingleRange(in.RangeHeader, obj.Size)
		if err != nil {
			return GetObjectResult{Object: obj}, err
		}
		isPartial = true
	} else if obj.Size > 0 {
		br = ByteRange{Start: 0, End: obj.Size - 1}
	}

	segs := make([]blob.SegmentRef, len(obj.Segments))
	for i, seg := range obj.Segments {
		segs[i] = blob.SegmentRef{
			BlobID: seg.BlobID,
			Length: seg.Length,
			CRC32C: seg.CRC32C,
		}
	}

	res := GetObjectResult{
		Object:    obj,
		Range:     br,
		IsPartial: isPartial,
	}
	if obj.Size > 0 {
		res.streamFn = func(streamCtx context.Context, w io.Writer) (int64, error) {
			streamOpts := blob.StreamOptions{
				Segments:       segs,
				RangeStart:     br.Start,
				RangeEnd:       br.End,
				VerifyChecksum: !isPartial,
				Leases:         s.leases,
			}
			return blob.StreamSegments(streamCtx, s.blobs, w, streamOpts)
		}
	}
	return res, nil
}

func (s *ObjectService) DeleteObject(ctx context.Context, callerKey, bucketName, key string) error {
	if err := ValidateObjectKey(key); err != nil {
		return err
	}
	b, err := s.requireOwnedBucket(ctx, bucketName, callerKey)
	if err != nil {
		return err
	}
	return s.meta.DeleteObject(ctx, b.ID, key, s.cfg.GCGrace)
}

type ListObjectsInput struct {
	CallerKey         string
	Bucket            string
	Prefix            string
	Delimiter         string
	MaxKeys           int
	StartAfter        string
	ContinuationToken string
}

type ListObjectsOutput struct {
	Objects               []metadata.Object
	CommonPrefixes        []string
	IsTruncated           bool
	NextContinuationToken string
}

func (s *ObjectService) ListObjectsV2(ctx context.Context, in ListObjectsInput) (ListObjectsOutput, error) {
	b, err := s.requireOwnedBucket(ctx, in.Bucket, in.CallerKey)
	if err != nil {
		return ListObjectsOutput{}, err
	}

	delim, err := metadata.ValidateDelimiter(in.Delimiter)
	if err != nil {
		return ListObjectsOutput{}, err
	}

	listOpts := metadata.ListObjectsOptions{
		BucketID:   b.ID,
		Prefix:     in.Prefix,
		Delimiter:  delim,
		MaxKeys:    in.MaxKeys,
		StartAfter: in.StartAfter,
	}
	if in.ContinuationToken != "" {
		tok, err := metadata.DecodeContinuationToken(in.ContinuationToken, s.cfg.TokenHMACKey)
		if err != nil {
			return ListObjectsOutput{}, err
		}
		listOpts.ResumeKey = tok.Key
		listOpts.ResumeGTE = tok.GTE
	}

	res, err := s.meta.ListObjectsV2(ctx, listOpts)
	if err != nil {
		return ListObjectsOutput{}, err
	}

	out := ListObjectsOutput{
		Objects:        res.Objects,
		CommonPrefixes: res.CommonPrefixes,
		IsTruncated:    res.IsTruncated,
	}
	if res.IsTruncated {
		tok := metadata.ContinuationToken{
			Key: res.NextResumeKey,
			GTE: res.NextResumeGTE,
		}
		encoded, err := metadata.EncodeContinuationToken(tok, s.cfg.TokenHMACKey)
		if err != nil {
			return ListObjectsOutput{}, err
		}
		out.NextContinuationToken = encoded
	}
	return out, nil
}

// --- Multipart Operations ---

func (s *ObjectService) CreateMultipartUpload(ctx context.Context, callerKey, bucketName, key string) (metadata.MultipartUpload, error) {
	if err := ValidateObjectKey(key); err != nil {
		return metadata.MultipartUpload{}, err
	}
	b, err := s.requireOwnedBucket(ctx, bucketName, callerKey)
	if err != nil {
		return metadata.MultipartUpload{}, err
	}
	uploadID, err := blob.NewUUIDv7()
	if err != nil {
		return metadata.MultipartUpload{}, err
	}
	return s.meta.CreateMultipartUpload(ctx, uploadID, b.ID, key)
}

type UploadPartInput struct {
	CallerKey      string
	Bucket         string
	Key            string
	UploadID       string
	PartNumber     int
	RequestID      string
	Body           io.Reader
	ExpectedSize   int64
	ExpectedMD5    string
	ExpectedSHA256 string
	OnChunkRead    func()
}

// UploadPart streams & fsyncs the part blob BEFORE opening a DB transaction (FOR SHARE).
func (s *ObjectService) UploadPart(ctx context.Context, in UploadPartInput) (metadata.MultipartPart, error) {
	if err := ValidateObjectKey(in.Key); err != nil {
		return metadata.MultipartPart{}, err
	}
	if in.PartNumber < 1 || in.PartNumber > 10000 {
		return metadata.MultipartPart{}, ErrInvalidPartNumber
	}
	if in.ExpectedSize > s.cfg.MaxPutSize {
		return metadata.MultipartPart{}, blob.ErrEntityTooLarge
	}

	if _, err := s.requireOwnedBucket(ctx, in.Bucket, in.CallerKey); err != nil {
		return metadata.MultipartPart{}, err
	}

	releaseSlot, err := s.acquireUploadSlot()
	if err != nil {
		return metadata.MultipartPart{}, err
	}
	defer releaseSlot()

	if err := s.blobs.CheckWatermark(ctx, in.ExpectedSize); err != nil {
		if errors.Is(err, blob.ErrInsufficientSpace) {
			return metadata.MultipartPart{}, ErrSlowDown
		}
		return metadata.MultipartPart{}, err
	}

	// Step (1): Write & fsync part blob first.
	writeOpts := blob.WriteOptions{
		RequestID:      in.RequestID,
		ExpectedSize:   in.ExpectedSize,
		MaxSize:        s.cfg.MaxPutSize,
		ExpectedMD5:    in.ExpectedMD5,
		ExpectedSHA256: in.ExpectedSHA256,
		OnChunkRead:    in.OnChunkRead,
	}
	writeRes, err := s.blobs.Put(ctx, in.Body, writeOpts)
	if err != nil {
		if errors.Is(err, blob.ErrInsufficientSpace) {
			return metadata.MultipartPart{}, ErrSlowDown
		}
		return metadata.MultipartPart{}, err
	}

	// Step (2): Upsert part row under FOR SHARE lock.
	part := metadata.MultipartPart{
		UploadID:   in.UploadID,
		PartNumber: in.PartNumber,
		BlobID:     writeRes.BlobID,
		Size:       writeRes.Size,
		ETag:       writeRes.MD5Hex,
		CRC32C:     writeRes.CRC32C,
	}
	if err := s.meta.UpsertMultipartPart(ctx, part, s.cfg.GCGrace); err != nil {
		if !errors.Is(err, metadata.ErrStoreUnavailable) {
			_ = s.meta.EnqueueGC(ctx, []string{writeRes.BlobID}, time.Now().UTC())
		}
		return metadata.MultipartPart{}, err
	}
	return part, nil
}

func (s *ObjectService) ListParts(ctx context.Context, callerKey, bucketName, key, uploadID string) ([]metadata.MultipartPart, error) {
	if err := ValidateObjectKey(key); err != nil {
		return nil, err
	}
	b, err := s.requireOwnedBucket(ctx, bucketName, callerKey)
	if err != nil {
		return nil, err
	}
	return s.meta.ListMultipartParts(ctx, uploadID, b.ID, key)
}

type CompleteMultipartInput struct {
	CallerKey   string
	Bucket      string
	Key         string
	UploadID    string
	ContentType string
	UserMeta    map[string]string
	Parts       []metadata.CompletePart
}

func (s *ObjectService) CompleteMultipartUpload(ctx context.Context, in CompleteMultipartInput) (metadata.Object, error) {
	if err := ValidateObjectKey(in.Key); err != nil {
		return metadata.Object{}, err
	}
	b, err := s.requireOwnedBucket(ctx, in.Bucket, in.CallerKey)
	if err != nil {
		return metadata.Object{}, err
	}
	newObjectID, err := blob.NewUUIDv7()
	if err != nil {
		return metadata.Object{}, err
	}

	contentType := in.ContentType
	if contentType == "" {
		contentType = "application/octet-stream"
	}

	params := metadata.CompleteMultipartParams{
		UploadID:    in.UploadID,
		BucketID:    b.ID,
		Key:         in.Key,
		NewObjectID: newObjectID,
		ContentType: contentType,
		UserMeta:    in.UserMeta,
		Parts:       in.Parts,
		MinPartSize: s.cfg.MinPartSize,
		MaxObjectSz: s.cfg.MaxObjectSize,
		GCGrace:     s.cfg.GCGrace,
		CompletedAt: time.Now().UTC(),
	}
	return s.meta.CompleteMultipartUpload(ctx, params)
}

func (s *ObjectService) AbortMultipartUpload(ctx context.Context, callerKey, bucketName, key, uploadID string) error {
	if err := ValidateObjectKey(key); err != nil {
		return err
	}
	b, err := s.requireOwnedBucket(ctx, bucketName, callerKey)
	if err != nil {
		return err
	}
	return s.meta.AbortMultipartUpload(ctx, uploadID, b.ID, key, s.cfg.GCGrace)
}
