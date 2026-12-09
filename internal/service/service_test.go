package service

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ngntu10/Go-S3-Engine/internal/blob"
	"github.com/ngntu10/Go-S3-Engine/internal/blob/localfs"
	"github.com/ngntu10/Go-S3-Engine/internal/metadata"
)

// Minimal in-memory metadata.Store stub for testing ObjectService main flows without Postgres.
type memMetaStore struct {
	buckets map[string]metadata.Bucket
	objects map[string]metadata.Object // "bucketID/key" -> Object
	gcQueue []string
	nextID  int64
}

func newMemMetaStore() *memMetaStore {
	return &memMetaStore{
		buckets: make(map[string]metadata.Bucket),
		objects: make(map[string]metadata.Object),
		nextID:  1,
	}
}

func (m *memMetaStore) CreateBucket(_ context.Context, name, ownerKey string) (metadata.Bucket, error) {
	if b, ok := m.buckets[name]; ok {
		if b.OwnerKey == ownerKey {
			return metadata.Bucket{}, metadata.ErrBucketAlreadyOwnedByYou
		}
		return metadata.Bucket{}, metadata.ErrBucketAlreadyExists
	}
	b := metadata.Bucket{ID: m.nextID, Name: name, OwnerKey: ownerKey, CreatedAt: time.Now().UTC()}
	m.nextID++
	m.buckets[name] = b
	return b, nil
}

func (m *memMetaStore) GetBucket(_ context.Context, name string) (metadata.Bucket, error) {
	b, ok := m.buckets[name]
	if !ok {
		return metadata.Bucket{}, metadata.ErrBucketNotFound
	}
	return b, nil
}

func (m *memMetaStore) ListBuckets(_ context.Context, ownerKey string) ([]metadata.Bucket, error) {
	var out []metadata.Bucket
	for _, b := range m.buckets {
		if b.OwnerKey == ownerKey {
			out = append(out, b)
		}
	}
	return out, nil
}

func (m *memMetaStore) DeleteBucket(_ context.Context, name, ownerKey string) error {
	b, ok := m.buckets[name]
	if !ok {
		return metadata.ErrBucketNotFound
	}
	if b.OwnerKey != ownerKey {
		return metadata.ErrAccessDenied
	}
	delete(m.buckets, name)
	return nil
}

func (m *memMetaStore) PutObject(_ context.Context, p metadata.PutObjectParams) (metadata.Object, error) {
	k := p.Key
	if _, exists := m.objects[k]; exists && p.IfNoneMatch {
		return metadata.Object{}, metadata.ErrPreconditionFailed
	}
	obj := metadata.Object{
		BucketID:     p.BucketID,
		Key:          p.Key,
		ObjectID:     p.ObjectID,
		Size:         p.Size,
		ETag:         p.ETag,
		ContentType:  p.ContentType,
		UserMeta:     p.UserMeta,
		LastModified: p.LastModified,
		Segments:     []metadata.Segment{p.Segment},
	}
	m.objects[k] = obj
	return obj, nil
}

func (m *memMetaStore) GetObject(_ context.Context, _ int64, key string) (metadata.Object, error) {
	obj, ok := m.objects[key]
	if !ok {
		return metadata.Object{}, metadata.ErrObjectNotFound
	}
	return obj, nil
}

func (m *memMetaStore) DeleteObject(_ context.Context, _ int64, key string, _ time.Duration) error {
	delete(m.objects, key)
	return nil
}

func (m *memMetaStore) ListObjectsV2(_ context.Context, _ metadata.ListObjectsOptions) (metadata.ListObjectsResult, error) {
	return metadata.ListObjectsResult{}, nil
}

func (m *memMetaStore) CreateMultipartUpload(_ context.Context, uploadID string, bucketID int64, key string) (metadata.MultipartUpload, error) {
	return metadata.MultipartUpload{UploadID: uploadID, BucketID: bucketID, Key: key, Status: "active"}, nil
}
func (m *memMetaStore) UpsertMultipartPart(_ context.Context, _ metadata.MultipartPart, _ time.Duration) error {
	return nil
}
func (m *memMetaStore) ListMultipartParts(_ context.Context, _ string, _ int64, _ string) ([]metadata.MultipartPart, error) {
	return nil, nil
}
func (m *memMetaStore) CompleteMultipartUpload(_ context.Context, _ metadata.CompleteMultipartParams) (metadata.Object, error) {
	return metadata.Object{}, nil
}
func (m *memMetaStore) AbortMultipartUpload(_ context.Context, _ string, _ int64, _ string, _ time.Duration) error {
	return nil
}
func (m *memMetaStore) EnqueueGC(_ context.Context, blobIDs []string, _ time.Time) error {
	m.gcQueue = append(m.gcQueue, blobIDs...)
	return nil
}
func (m *memMetaStore) ClaimExpiredGC(_ context.Context, _ int) ([]metadata.GCEntry, error) {
	return nil, nil
}
func (m *memMetaStore) DeleteGCEntries(_ context.Context, _ []string) error { return nil }
func (m *memMetaStore) CountGCQueue(_ context.Context) (int64, time.Duration, error) {
	return int64(len(m.gcQueue)), 0, nil
}
func (m *memMetaStore) FilterReferencedBlobs(_ context.Context, _ []string) (map[string]struct{}, error) {
	return nil, nil
}
func (m *memMetaStore) AbortStaleMultipartUploads(_ context.Context, _ time.Time, _ time.Duration) (int64, error) {
	return 0, nil
}
func (m *memMetaStore) PruneClosedMultipartUploads(_ context.Context, _ time.Time) (int64, error) {
	return 0, nil
}

func TestObjectService_MainFlow(t *testing.T) {
	ctx := context.Background()
	blobStore, err := localfs.New(localfs.Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("localfs.New: %v", err)
	}
	metaStore := newMemMetaStore()
	svc := New(blobStore, metaStore, blob.NewLeaseRegistry(), Config{
		TokenHMACKey: []byte("test-hmac-key"),
	})

	// 1. CreateBucket & Ownership isolation (bob cannot access alice's bucket)
	if _, err := svc.CreateBucket(ctx, "alice", "media"); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	if _, err := svc.HeadBucket(ctx, "bob", "media"); !errors.Is(err, metadata.ErrAccessDenied) {
		t.Fatalf("expected ErrAccessDenied for bob, got %v", err)
	}

	// 2. PutObject -> Blob written first, then Metadata committed
	payload := "hello-go-s3-object-service"
	putIn := PutObjectInput{
		CallerKey:    "alice",
		Bucket:       "media",
		Key:          "docs/hello.txt",
		RequestID:    "req-1",
		Body:         strings.NewReader(payload),
		ExpectedSize: int64(len(payload)),
		ContentType:  "text/plain",
	}
	obj, err := svc.PutObject(ctx, putIn)
	if err != nil {
		t.Fatalf("PutObject: %v", err)
	}

	// 3. If-None-Match: * on existing key returns 412 and enqueues newly written blob to gc_queue
	putIn.Body = strings.NewReader("overwrite-attempt")
	putIn.ExpectedSize = int64(len("overwrite-attempt"))
	putIn.IfNoneMatch = true
	if _, err := svc.PutObject(ctx, putIn); !errors.Is(err, metadata.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed, got %v", err)
	}
	if len(metaStore.gcQueue) != 1 {
		t.Fatalf("expected rejected blob enqueued to gc_queue, got %d", len(metaStore.gcQueue))
	}

	// 4. GetObject (full stream + Range + 304 If-None-Match)
	getRes, err := svc.GetObject(ctx, GetObjectInput{CallerKey: "alice", Bucket: "media", Key: "docs/hello.txt"})
	if err != nil {
		t.Fatalf("GetObject full: %v", err)
	}
	var out bytes.Buffer
	if _, err := getRes.Stream(ctx, &out); err != nil || out.String() != payload {
		t.Fatalf("Stream mismatch: err=%v got=%q", err, out.String())
	}

	rangeRes, err := svc.GetObject(ctx, GetObjectInput{CallerKey: "alice", Bucket: "media", Key: "docs/hello.txt", RangeHeader: "bytes=0-4"})
	if err != nil || !rangeRes.IsPartial {
		t.Fatalf("GetObject range failed: err=%v partial=%v", err, rangeRes.IsPartial)
	}
	out.Reset()
	if _, err := rangeRes.Stream(ctx, &out); err != nil || out.String() != "hello" {
		t.Fatalf("Range stream mismatch: err=%v got=%q", err, out.String())
	}

	_, err = svc.HeadObject(ctx, GetObjectInput{
		CallerKey:    "alice",
		Bucket:       "media",
		Key:          "docs/hello.txt",
		Conditionals: Conditionals{IfNoneMatch: `"` + obj.ETag + `"`},
	})
	if !errors.Is(err, ErrNotModified) {
		t.Fatalf("expected ErrNotModified on matching If-None-Match, got %v", err)
	}
}
