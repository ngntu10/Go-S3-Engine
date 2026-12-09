package protocol

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"

	"github.com/ngntu10/Go-S3-Engine/internal/auth"
	"github.com/ngntu10/Go-S3-Engine/internal/blob"
	"github.com/ngntu10/Go-S3-Engine/internal/blob/localfs"
	"github.com/ngntu10/Go-S3-Engine/internal/metadata"
	"github.com/ngntu10/Go-S3-Engine/internal/service"
)

// Minimal in-memory metadata.Store for main-flow HTTP protocol tests.
type stubMeta struct {
	buckets map[string]metadata.Bucket
	objects map[string]metadata.Object
	nextID  int64
}

func newStubMeta() *stubMeta {
	return &stubMeta{
		buckets: make(map[string]metadata.Bucket),
		objects: make(map[string]metadata.Object),
		nextID:  1,
	}
}

func (m *stubMeta) CreateBucket(_ context.Context, name, owner string) (metadata.Bucket, error) {
	b := metadata.Bucket{ID: m.nextID, Name: name, OwnerKey: owner, CreatedAt: time.Now().UTC()}
	m.nextID++
	m.buckets[name] = b
	return b, nil
}
func (m *stubMeta) GetBucket(_ context.Context, name string) (metadata.Bucket, error) {
	b, ok := m.buckets[name]
	if !ok {
		return metadata.Bucket{}, metadata.ErrBucketNotFound
	}
	return b, nil
}
func (m *stubMeta) ListBuckets(_ context.Context, owner string) ([]metadata.Bucket, error) {
	var out []metadata.Bucket
	for _, b := range m.buckets {
		if b.OwnerKey == owner {
			out = append(out, b)
		}
	}
	return out, nil
}
func (m *stubMeta) DeleteBucket(_ context.Context, name, _ string) error {
	delete(m.buckets, name)
	return nil
}
func (m *stubMeta) PutObject(_ context.Context, p metadata.PutObjectParams) (metadata.Object, error) {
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
	m.objects[p.Key] = obj
	return obj, nil
}
func (m *stubMeta) GetObject(_ context.Context, _ int64, key string) (metadata.Object, error) {
	obj, ok := m.objects[key]
	if !ok {
		return metadata.Object{}, metadata.ErrObjectNotFound
	}
	return obj, nil
}
func (m *stubMeta) DeleteObject(_ context.Context, _ int64, key string, _ time.Duration) error {
	delete(m.objects, key)
	return nil
}
func (m *stubMeta) ListObjectsV2(_ context.Context, _ metadata.ListObjectsOptions) (metadata.ListObjectsResult, error) {
	var objs []metadata.Object
	for _, o := range m.objects {
		objs = append(objs, o)
	}
	return metadata.ListObjectsResult{Objects: objs}, nil
}
func (m *stubMeta) CreateMultipartUpload(_ context.Context, id string, bid int64, key string) (metadata.MultipartUpload, error) {
	return metadata.MultipartUpload{UploadID: id, BucketID: bid, Key: key, Status: "active"}, nil
}
func (m *stubMeta) UpsertMultipartPart(_ context.Context, _ metadata.MultipartPart, _ time.Duration) error {
	return nil
}
func (m *stubMeta) ListMultipartParts(_ context.Context, _ string, _ int64, _ string) ([]metadata.MultipartPart, error) {
	return nil, nil
}
func (m *stubMeta) CompleteMultipartUpload(_ context.Context, _ metadata.CompleteMultipartParams) (metadata.Object, error) {
	return metadata.Object{}, nil
}
func (m *stubMeta) AbortMultipartUpload(_ context.Context, _ string, _ int64, _ string, _ time.Duration) error {
	return nil
}
func (m *stubMeta) EnqueueGC(_ context.Context, _ []string, _ time.Time) error           { return nil }
func (m *stubMeta) ClaimExpiredGC(_ context.Context, _ int) ([]metadata.GCEntry, error)  { return nil, nil }
func (m *stubMeta) DeleteGCEntries(_ context.Context, _ []string) error                  { return nil }
func (m *stubMeta) CountGCQueue(_ context.Context) (int64, time.Duration, error)         { return 0, 0, nil }
func (m *stubMeta) FilterReferencedBlobs(_ context.Context, _ []string) (map[string]struct{}, error) {
	return nil, nil
}
func (m *stubMeta) AbortStaleMultipartUploads(_ context.Context, _ time.Time, _ time.Duration) (int64, error) {
	return 0, nil
}
func (m *stubMeta) PruneClosedMultipartUploads(_ context.Context, _ time.Time) (int64, error) {
	return 0, nil
}

func TestProtocol_MainHTTPFlowAndAWSChunked(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()

	cipher, err := auth.NewSecretCipher(bytes.Repeat([]byte{0x11}, 32))
	if err != nil {
		t.Fatalf("NewSecretCipher: %v", err)
	}
	credStore := auth.NewEncryptedMemoryStore(cipher)
	creds := aws.Credentials{AccessKeyID: "minioadmin", SecretAccessKey: "minioadmin-secret"}
	if err := credStore.Put(creds.AccessKeyID, creds.SecretAccessKey); err != nil {
		t.Fatalf("credStore.Put: %v", err)
	}

	verifier := &auth.Verifier{Creds: credStore, Region: "us-east-1", Now: func() time.Time { return now }}
	blobStore, err := localfs.New(localfs.Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("localfs.New: %v", err)
	}
	svc := service.New(blobStore, newStubMeta(), blob.NewLeaseRegistry(), service.Config{TokenHMACKey: []byte("hmac-key")})
	handler := NewHandler(verifier, svc, slog.New(slog.NewTextHandler(io.Discard, nil)), Hooks{})

	signer := v4.NewSigner(func(s *v4.SignerOptions) { s.DisableURIPathEscaping = true })
	doSigned := func(method, path string, body []byte, payloadHash string, extraHeaders map[string]string) *http.Response {
		t.Helper()
		var rdr io.Reader
		if body != nil {
			rdr = bytes.NewReader(body)
		}
		req, err := http.NewRequestWithContext(ctx, method, "http://localhost:9000"+path, rdr)
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}
		req.Header.Set("X-Amz-Content-Sha256", payloadHash)
		for k, v := range extraHeaders {
			req.Header.Set(k, v)
		}
		if err := signer.SignHTTP(ctx, creds, req, payloadHash, "s3", "us-east-1", now); err != nil {
			t.Fatalf("SignHTTP: %v", err)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec.Result()
	}

	emptySHA := hex.EncodeToString(sha256.New().Sum(nil))

	// 1. CreateBucket
	resp := doSigned(http.MethodPut, "/media", nil, emptySHA, nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("CreateBucket status=%d", resp.StatusCode)
	}

	// 2. PutObject using aws-chunked + CRC32C trailer
	plain := []byte("hello-aws-chunked-go-s3")
	var crcSum [4]byte
	binary.BigEndian.PutUint32(crcSum[:], crc32.Checksum(plain, chunkCastagnoli))
	crcB64 := base64.StdEncoding.EncodeToString(crcSum[:])
	framed := fmt.Sprintf("%x\r\n%s\r\n0\r\nx-amz-checksum-crc32c:%s\r\n\r\n", len(plain), plain, crcB64)

	resp = doSigned(http.MethodPut, "/media/dir//hello.txt", []byte(framed), "STREAMING-UNSIGNED-PAYLOAD-TRAILER", map[string]string{
		"Content-Encoding":             "aws-chunked",
		"X-Amz-Decoded-Content-Length": fmt.Sprintf("%d", len(plain)),
		"X-Amz-Meta-Author":            "ngntu10",
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.Header.Get("ETag") == "" {
		t.Fatalf("PutObject chunked failed: status=%d etag=%q", resp.StatusCode, resp.Header.Get("ETag"))
	}

	// 3. GetObject (verifying '//' preserved in key, decoded bytes, and user meta)
	resp = doSigned(http.MethodGet, "/media/dir//hello.txt", nil, emptySHA, nil)
	gotBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !bytes.Equal(gotBody, plain) || resp.Header.Get("X-Amz-Meta-Author") != "ngntu10" {
		t.Fatalf("GetObject mismatch: status=%d body=%q meta=%q", resp.StatusCode, gotBody, resp.Header.Get("X-Amz-Meta-Author"))
	}

	// 4. GetObject Byte-Range (206 Partial Content)
	resp = doSigned(http.MethodGet, "/media/dir//hello.txt", nil, emptySHA, map[string]string{"Range": "bytes=0-4"})
	partBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusPartialContent || string(partBody) != "hello" {
		t.Fatalf("Range GetObject mismatch: status=%d body=%q", resp.StatusCode, partBody)
	}
}
