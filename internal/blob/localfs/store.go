package localfs

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"golang.org/x/sys/unix"

	"github.com/ngntu10/Go-S3-Engine/internal/blob"
)

const (
	// StreamBufSize is the fixed 64 KiB buffer size pooled via sync.Pool for bounded memory streaming.
	StreamBufSize = 64 * 1024
)

var (
	_ blob.Store       = (*Store)(nil)
	_ blob.RangeOpener = (*Store)(nil)

	castagnoliTable = crc32.MakeTable(crc32.Castagnoli)

	bufPool = sync.Pool{
		New: func() any {
			b := make([]byte, StreamBufSize)
			return &b
		},
	}
)

// Config configures LocalFS storage behavior.
type Config struct {
	DataDir        string
	MinFreePercent float64 // default 5.0
}

// Store implements blob.Store on a single local POSIX filesystem (XFS/ext4/APFS).
// tmp/ and blobs/ live under DataDir on the same mount to guarantee atomic os.Rename.
type Store struct {
	rootDir        string
	tmpDir         string
	blobsDir       string
	minFreePercent float64
}

// New initializes the local filesystem layout (<DataDir>/tmp and <DataDir>/blobs).
func New(cfg Config) (*Store, error) {
	if cfg.DataDir == "" {
		return nil, errors.New("localfs: DataDir is required")
	}
	minFree := cfg.MinFreePercent
	if minFree <= 0 {
		minFree = 5.0
	}

	root, err := filepath.Abs(cfg.DataDir)
	if err != nil {
		return nil, fmt.Errorf("localfs: resolve data dir: %w", err)
	}
	tmpDir := filepath.Join(root, "tmp")
	blobsDir := filepath.Join(root, "blobs")

	if err := os.MkdirAll(tmpDir, 0o750); err != nil {
		return nil, fmt.Errorf("localfs: create tmp dir: %w", err)
	}
	if err := os.MkdirAll(blobsDir, 0o750); err != nil {
		return nil, fmt.Errorf("localfs: create blobs dir: %w", err)
	}

	return &Store{
		rootDir:        root,
		tmpDir:         tmpDir,
		blobsDir:       blobsDir,
		minFreePercent: minFree,
	}, nil
}

// BlobPath returns the deterministic sharded path /data/blobs/<xx>/<yy>/<uuidv7>.
func (s *Store) BlobPath(blobID string) (string, error) {
	xx, yy, err := blob.ShardDirs(blobID)
	if err != nil {
		return "", err
	}
	return filepath.Join(s.blobsDir, xx, yy, blobID), nil
}

// Put executes the 4 on-disk steps of the 5-step atomic write pipeline:
//  1. Stream r into tmp/<req-id>.tmp using a pooled 64 KiB buffer, computing MD5 + SHA-256 + CRC32C.
//  2. file.Sync() to persist data & inode metadata.
//  3. os.Rename(tmpPath, dstPath) atomically on the same mount.
//  4. dir.Sync() on the parent directory so the rename itself survives power loss.
func (s *Store) Put(ctx context.Context, r io.Reader, opts blob.WriteOptions) (blob.WriteResult, error) {
	blobID := opts.BlobID
	if blobID != "" {
		if err := blob.ValidateBlobID(blobID); err != nil {
			return blob.WriteResult{}, err
		}
	} else {
		var err error
		blobID, err = blob.NewUUIDv7()
		if err != nil {
			return blob.WriteResult{}, err
		}
	}

	tmpName := opts.RequestID
	if tmpName == "" {
		tmpName = blobID
	}
	// Sanitize tmpName to a single path segment.
	tmpName = filepath.Base(tmpName)
	tmpPath := filepath.Join(s.tmpDir, tmpName+"-"+blobID+".tmp")

	tmpFile, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o640)
	if err != nil {
		return blob.WriteResult{}, mapDiskErr(fmt.Errorf("create tmp blob: %w", err))
	}

	committed := false
	defer func() {
		if !committed {
			_ = tmpFile.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	md5Hash := md5.New()
	sha256Hash := sha256.New()
	crcHash := crc32.New(castagnoliTable)

	bufPtr := bufPool.Get().(*[]byte)
	buf := *bufPtr
	defer bufPool.Put(bufPtr)

	var written int64
	for {
		if err := ctx.Err(); err != nil {
			return blob.WriteResult{}, err
		}

		n, readErr := r.Read(buf)
		if n > 0 {
			if opts.OnChunkRead != nil {
				opts.OnChunkRead()
			}
			written += int64(n)
			if opts.MaxSize > 0 && written > opts.MaxSize {
				return blob.WriteResult{}, blob.ErrEntityTooLarge
			}
			if opts.ExpectedSize >= 0 && written > opts.ExpectedSize {
				return blob.WriteResult{}, blob.ErrEntityTooLarge
			}

			chunk := buf[:n]
			if _, wErr := tmpFile.Write(chunk); wErr != nil {
				return blob.WriteResult{}, mapDiskErr(fmt.Errorf("write tmp blob: %w", wErr))
			}
			_, _ = md5Hash.Write(chunk)
			_, _ = sha256Hash.Write(chunk)
			_, _ = crcHash.Write(chunk)
		}

		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return blob.WriteResult{}, fmt.Errorf("read request body: %w", readErr)
		}
	}

	// Verify exact byte count when Content-Length was provided.
	if opts.ExpectedSize >= 0 && written != opts.ExpectedSize {
		return blob.WriteResult{}, blob.ErrIncompleteBody
	}

	md5Raw := md5Hash.Sum(nil)
	md5Hex := hex.EncodeToString(md5Raw)
	sha256Hex := hex.EncodeToString(sha256Hash.Sum(nil))
	crcVal := crcHash.Sum32()

	// Verify integrity digests BEFORE fsync/rename so invalid uploads never reach blobs/.
	if opts.ExpectedMD5 != "" && !strings.EqualFold(md5Hex, opts.ExpectedMD5) {
		return blob.WriteResult{}, blob.ErrBadDigest
	}
	if opts.ExpectedSHA256 != "" && !strings.EqualFold(sha256Hex, opts.ExpectedSHA256) {
		return blob.WriteResult{}, blob.ErrContentSHA256Mismatch
	}

	// Step 2: fsync file data & inode metadata.
	if err := tmpFile.Sync(); err != nil {
		return blob.WriteResult{}, mapDiskErr(fmt.Errorf("fsync tmp blob: %w", err))
	}
	if err := tmpFile.Close(); err != nil {
		return blob.WriteResult{}, mapDiskErr(fmt.Errorf("close tmp blob: %w", err))
	}

	dstPath, err := s.BlobPath(blobID)
	if err != nil {
		return blob.WriteResult{}, err
	}
	dstDir := filepath.Dir(dstPath)
	if err := os.MkdirAll(dstDir, 0o750); err != nil {
		return blob.WriteResult{}, mapDiskErr(fmt.Errorf("create shard dir: %w", err))
	}

	// Step 3: Atomic rename from tmp/ into blobs/xx/yy/<uuidv7>.
	if err := os.Rename(tmpPath, dstPath); err != nil {
		return blob.WriteResult{}, mapDiskErr(fmt.Errorf("atomic rename blob: %w", err))
	}
	committed = true

	// Step 4: fsync parent directory so the rename entry survives sudden power loss.
	if err := syncDir(dstDir); err != nil {
		return blob.WriteResult{}, fmt.Errorf("fsync shard dir: %w", err)
	}

	return blob.WriteResult{
		BlobID:    blobID,
		Size:      written,
		MD5Hex:    md5Hex,
		MD5Raw:    md5Raw,
		SHA256Hex: sha256Hex,
		CRC32C:    crcVal,
	}, nil
}

// Open returns a read-only *os.File (as io.ReadCloser) for blobID.
// Note: Callers can type-assert io.ReadSeeker for O(1) lseek(2) byte-range reads.
func (s *Store) Open(_ context.Context, blobID string) (io.ReadCloser, error) {
	p, err := s.BlobPath(blobID)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(p)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, blob.ErrNotFound
		}
		return nil, fmt.Errorf("open blob %s: %w", blobID, err)
	}
	return f, nil
}

// OpenRange opens blobID, seeks directly to offset via lseek(2), and caps reads to length bytes when length > 0.
func (s *Store) OpenRange(ctx context.Context, blobID string, offset, length int64) (io.ReadCloser, error) {
	rc, err := s.Open(ctx, blobID)
	if err != nil {
		return nil, err
	}
	f := rc.(*os.File)
	if offset > 0 {
		if _, err := f.Seek(offset, io.SeekStart); err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("seek blob %s to %d: %w", blobID, offset, err)
		}
	}
	if length > 0 {
		return &limitedReadCloser{
			Reader: io.LimitReader(f, length),
			Closer: f,
		}, nil
	}
	return f, nil
}

type limitedReadCloser struct {
	io.Reader
	io.Closer
}

// Delete removes a blob file. ENOENT is treated as success for idempotent GC.
func (s *Store) Delete(_ context.Context, blobID string) error {
	p, err := s.BlobPath(blobID)
	if err != nil {
		return err
	}
	err = os.Remove(p)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("delete blob %s: %w", blobID, err)
	}
	return nil
}

// DiskUsage inspects filesystem free/total space via unix.Statfs and totals tmp/ bytes.
func (s *Store) DiskUsage(_ context.Context) (blob.DiskStats, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(s.rootDir, &st); err != nil {
		return blob.DiskStats{}, fmt.Errorf("statfs %s: %w", s.rootDir, err)
	}
	bsize := uint64(st.Bsize)
	total := st.Blocks * bsize
	free := st.Bavail * bsize

	var tmpBytes int64
	entries, err := os.ReadDir(s.tmpDir)
	if err == nil {
		for _, e := range entries {
			if info, infoErr := e.Info(); infoErr == nil && !info.IsDir() {
				tmpBytes += info.Size()
			}
		}
	}

	return blob.DiskStats{
		TotalBytes: total,
		FreeBytes:  free,
		TmpBytes:   tmpBytes,
	}, nil
}

// CheckWatermark enforces the mandatory pre-upload guard:
// reject with ErrInsufficientSpace if free < minFreePercent OR free < 2 * incomingSize.
func (s *Store) CheckWatermark(ctx context.Context, incomingSize int64) error {
	stats, err := s.DiskUsage(ctx)
	if err != nil {
		return err
	}
	if stats.TotalBytes == 0 {
		return blob.ErrInsufficientSpace
	}
	freePct := (float64(stats.FreeBytes) / float64(stats.TotalBytes)) * 100.0
	if freePct < s.minFreePercent {
		return blob.ErrInsufficientSpace
	}
	if incomingSize > 0 && stats.FreeBytes < uint64(incomingSize)*2 {
		return blob.ErrInsufficientSpace
	}
	return nil
}

// CleanupTmp wipes all leftover files in /data/tmp/ on startup.
func (s *Store) CleanupTmp(_ context.Context) (int, error) {
	entries, err := os.ReadDir(s.tmpDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, fmt.Errorf("read tmp dir: %w", err)
	}
	removed := 0
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		if err := os.Remove(filepath.Join(s.tmpDir, e.Name())); err != nil && !errors.Is(err, os.ErrNotExist) {
			return removed, fmt.Errorf("remove tmp file %s: %w", e.Name(), err)
		}
		removed++
	}
	return removed, nil
}

// WalkBlobs walks /data/blobs/<xx>/<yy>/<uuidv7> for the Orphan Scanner worker.
func (s *Store) WalkBlobs(ctx context.Context, fn func(blob.BlobMeta) error) error {
	return filepath.WalkDir(s.blobsDir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return err
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if d.IsDir() {
			return nil
		}
		name := d.Name()
		if blob.ValidateBlobID(name) != nil {
			return nil
		}
		info, infoErr := d.Info()
		if infoErr != nil {
			if errors.Is(infoErr, os.ErrNotExist) {
				return nil
			}
			return infoErr
		}
		return fn(blob.BlobMeta{
			BlobID:  name,
			Size:    info.Size(),
			ModTime: info.ModTime(),
		})
	})
}

func syncDir(dirPath string) error {
	d, err := os.Open(dirPath)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

func mapDiskErr(err error) error {
	if errors.Is(err, unix.ENOSPC) {
		return blob.ErrInsufficientSpace
	}
	return err
}
