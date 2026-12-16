package localfs

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ngntu10/Go-S3-Engine/internal/blob"
)

func TestStore_PutOpenDeleteAndSharding(t *testing.T) {
	ctx := context.Background()
	store, err := New(Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	payload := bytes.Repeat([]byte("hello-go-s3-engine-"), 5000) // ~95 KiB (> 1 pooled 64 KiB chunk)
	expMD5 := md5.Sum(payload)
	expSHA := sha256.Sum256(payload)
	expCRC := crc32.Checksum(payload, crc32.MakeTable(crc32.Castagnoli))

	chunks := 0
	res, err := store.Put(ctx, bytes.NewReader(payload), blob.WriteOptions{
		RequestID:      "req-001",
		ExpectedSize:   int64(len(payload)),
		ExpectedMD5:    hex.EncodeToString(expMD5[:]),
		ExpectedSHA256: hex.EncodeToString(expSHA[:]),
		OnChunkRead:    func() { chunks++ },
	})
	if err != nil {
		t.Fatalf("Put: %v", err)
	}

	if chunks < 2 {
		t.Fatalf("expected >= 2 chunk callbacks for 95 KiB payload, got %d", chunks)
	}
	if res.Size != int64(len(payload)) {
		t.Fatalf("size mismatch: got %d want %d", res.Size, len(payload))
	}
	if res.CRC32C != expCRC {
		t.Fatalf("crc32c mismatch: got %08x want %08x", res.CRC32C, expCRC)
	}

	// Verify sharding uses the LAST 4 hex chars of UUIDv7.
	xx, yy, err := blob.ShardDirs(res.BlobID)
	if err != nil {
		t.Fatalf("ShardDirs: %v", err)
	}
	expectedPath := filepath.Join(store.blobsDir, xx, yy, res.BlobID)
	if _, err := os.Stat(expectedPath); err != nil {
		t.Fatalf("expected blob at %s: %v", expectedPath, err)
	}

	// Verify tmp/ is completely clean after commit.
	tmpEntries, err := os.ReadDir(store.tmpDir)
	if err != nil {
		t.Fatalf("ReadDir tmp: %v", err)
	}
	if len(tmpEntries) != 0 {
		t.Fatalf("expected empty tmp dir, found %d entries", len(tmpEntries))
	}

	// Verify WalkBlobs finds the committed blob.
	found := 0
	if err := store.WalkBlobs(ctx, func(m blob.BlobMeta) error {
		if m.BlobID == res.BlobID && m.Size == res.Size {
			found++
		}
		return nil
	}); err != nil {
		t.Fatalf("WalkBlobs: %v", err)
	}
	if found != 1 {
		t.Fatalf("expected WalkBlobs to find 1 blob, found %d", found)
	}

	// Verify Delete is idempotent (second Delete ignores ENOENT).
	if err := store.Delete(ctx, res.BlobID); err != nil {
		t.Fatalf("first Delete: %v", err)
	}
	if err := store.Delete(ctx, res.BlobID); err != nil {
		t.Fatalf("second Delete (idempotent ENOENT): %v", err)
	}

	// Verify explicit BlobID assignment (used by replicated storage nodes and repair).
	assignedID, err := blob.NewUUIDv7()
	if err != nil {
		t.Fatalf("NewUUIDv7: %v", err)
	}
	assignedOpts := blob.WriteOptions{
		BlobID:       assignedID,
		RequestID:    "req-assigned",
		ExpectedSize: 5,
	}
	assignedRes, err := store.Put(ctx, strings.NewReader("hello"), assignedOpts)
	if err != nil {
		t.Fatalf("Put with assigned BlobID: %v", err)
	}
	if assignedRes.BlobID != assignedID {
		t.Fatalf("assigned blob id mismatch: got %s want %s", assignedRes.BlobID, assignedID)
	}
}

func TestStore_PutValidationCleansUpTmp(t *testing.T) {
	ctx := context.Background()
	store, err := New(Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	cases := []struct {
		name    string
		body    string
		opts    blob.WriteOptions
		wantErr error
	}{
		{
			name:    "incomplete body",
			body:    "short",
			opts:    blob.WriteOptions{RequestID: "r1", ExpectedSize: 100},
			wantErr: blob.ErrIncompleteBody,
		},
		{
			name:    "bad md5",
			body:    "hello",
			opts:    blob.WriteOptions{RequestID: "r2", ExpectedSize: 5, ExpectedMD5: strings.Repeat("0", 32)},
			wantErr: blob.ErrBadDigest,
		},
		{
			name:    "bad sha256",
			body:    "hello",
			opts:    blob.WriteOptions{RequestID: "r3", ExpectedSize: 5, ExpectedSHA256: strings.Repeat("f", 64)},
			wantErr: blob.ErrContentSHA256Mismatch,
		},
		{
			name:    "exceeds max size",
			body:    "0123456789",
			opts:    blob.WriteOptions{RequestID: "r4", ExpectedSize: -1, MaxSize: 4},
			wantErr: blob.ErrEntityTooLarge,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := store.Put(ctx, strings.NewReader(tc.body), tc.opts)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("got err=%v, want %v", err, tc.wantErr)
			}
		})
	}

	// Zero leftover files in tmp/ and blobs/.
	tmpEntries, _ := os.ReadDir(store.tmpDir)
	if len(tmpEntries) != 0 {
		t.Fatalf("expected 0 leftover tmp files, got %d", len(tmpEntries))
	}
}

func TestStore_CleanupTmpAndWatermark(t *testing.T) {
	ctx := context.Background()
	store, err := New(Config{DataDir: t.TempDir(), MinFreePercent: 5})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// Simulate leftover tmp files from a crash.
	for _, name := range []string{"crash-1.tmp", "crash-2.tmp"} {
		if err := os.WriteFile(filepath.Join(store.tmpDir, name), []byte("partial"), 0o640); err != nil {
			t.Fatalf("write tmp: %v", err)
		}
	}
	removed, err := store.CleanupTmp(ctx)
	if err != nil {
		t.Fatalf("CleanupTmp: %v", err)
	}
	if removed != 2 {
		t.Fatalf("expected 2 tmp files removed, got %d", removed)
	}

	// Watermark must reject an impossibly huge incoming upload (2 * incomingSize > free).
	if err := store.CheckWatermark(ctx, 1<<60); !errors.Is(err, blob.ErrInsufficientSpace) {
		t.Fatalf("expected ErrInsufficientSpace for huge upload, got %v", err)
	}
}

func TestStreamSegments_RangeSeekAndBitRotHoldLastChunk(t *testing.T) {
	ctx := context.Background()
	store, err := New(Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// Create 3 segments (simulating a multipart object: 100 KiB each = 300 KiB total).
	partA := bytes.Repeat([]byte("A"), 100*1024)
	partB := bytes.Repeat([]byte("B"), 100*1024)
	partC := bytes.Repeat([]byte("C"), 100*1024)

	var segs []blob.SegmentRef
	for _, part := range [][]byte{partA, partB, partC} {
		res, err := store.Put(ctx, bytes.NewReader(part), blob.WriteOptions{ExpectedSize: int64(len(part))})
		if err != nil {
			t.Fatalf("Put part: %v", err)
		}
		segs = append(segs, blob.SegmentRef{BlobID: res.BlobID, Length: res.Size, CRC32C: res.CRC32C})
	}

	leases := blob.NewLeaseRegistry()

	// 1. Test Byte-Range Seek across segment boundary (partA tail -> partB -> partC head).
	var rangeOut bytes.Buffer
	start := int64(100*1024 - 10)
	end := int64(200*1024 + 9) // 10 'A's + 100 KiB 'B's + 10 'C's
	n, err := blob.StreamSegments(ctx, store, &rangeOut, blob.StreamOptions{
		Segments:       segs,
		RangeStart:     start,
		RangeEnd:       end,
		VerifyChecksum: false,
		Leases:         leases,
	})
	if err != nil {
		t.Fatalf("range StreamSegments: %v", err)
	}
	wantLen := end - start + 1
	if n != wantLen || int64(rangeOut.Len()) != wantLen {
		t.Fatalf("range len mismatch: n=%d buf=%d want=%d", n, rangeOut.Len(), wantLen)
	}
	gotBytes := rangeOut.Bytes()
	if !bytes.Equal(gotBytes[:10], bytes.Repeat([]byte("A"), 10)) ||
		!bytes.Equal(gotBytes[len(gotBytes)-10:], bytes.Repeat([]byte("C"), 10)) {
		t.Fatal("range boundary bytes did not match expected A...B...C slices")
	}
	if leases.ActiveCount() != 0 {
		t.Fatalf("expected leases released after stream, got %d", leases.ActiveCount())
	}

	// 2. Test Full GET succeeds with CRC32C verification.
	var fullOut bytes.Buffer
	totalSize := int64(300 * 1024)
	n, err = blob.StreamSegments(ctx, store, &fullOut, blob.StreamOptions{
		Segments:       segs,
		RangeStart:     0,
		RangeEnd:       totalSize - 1,
		VerifyChecksum: true,
		Leases:         leases,
	})
	if err != nil {
		t.Fatalf("full StreamSegments: %v", err)
	}
	if n != totalSize {
		t.Fatalf("full len mismatch: got %d want %d", n, totalSize)
	}

	// 3. Simulate bit-rot: flip 1 bit in partB on disk!
	partBPath, err := store.BlobPath(segs[1].BlobID)
	if err != nil {
		t.Fatalf("BlobPath: %v", err)
	}
	raw, err := os.ReadFile(partBPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	raw[len(raw)-1] ^= 0x01 // flip 1 bit in the very last byte of partB
	if err := os.WriteFile(partBPath, raw, 0o640); err != nil {
		t.Fatalf("corrupt partB: %v", err)
	}

	var corruptOut bytes.Buffer
	n, err = blob.StreamSegments(ctx, store, &corruptOut, blob.StreamOptions{
		Segments:       segs,
		RangeStart:     0,
		RangeEnd:       totalSize - 1,
		VerifyChecksum: true,
		Leases:         leases,
	})
	if !errors.Is(err, blob.ErrChecksumMismatch) {
		t.Fatalf("expected ErrChecksumMismatch on flipped bit, got err=%v", err)
	}
	// Crucial invariant: the last chunk of partB MUST have been held back so written bytes < totalSize!
	if n >= totalSize || int64(corruptOut.Len()) >= totalSize {
		t.Fatalf("expected held-back bytes < %d on bit-rot, got n=%d", totalSize, n)
	}
}
