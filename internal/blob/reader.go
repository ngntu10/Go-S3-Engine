package blob

import (
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"sync"
)

const readBufSize = 64 * 1024

var (
	// ErrChecksumMismatch signals on-disk bit-rot detected during full-object streaming GET.
	// The HTTP layer MUST log, increment checksum_mismatch_total, and panic(http.ErrAbortHandler).
	ErrChecksumMismatch = errors.New("blob crc32c checksum mismatch (bit-rot detected)")

	readCastagnoli = crc32.MakeTable(crc32.Castagnoli)

	readBufPool = sync.Pool{
		New: func() any {
			b := make([]byte, readBufSize)
			return &b
		},
	}
)

// SegmentRef describes a single ordered blob segment to stream.
type SegmentRef struct {
	BlobID string
	Length int64
	CRC32C uint32
}

// StreamOptions configures safe lazy-FD streaming of single- or multi-segment objects.
type StreamOptions struct {
	Segments       []SegmentRef
	RangeStart     int64 // inclusive start byte (0 for full GET)
	RangeEnd       int64 // inclusive end byte (totalSize-1 for full GET)
	VerifyChecksum bool  // true for full-object GET; holds back the final chunk per segment until CRC32C matches
	Leases         *LeaseRegistry
}

// StreamSegments lazily opens one segment at a time, streams through pooled 64 KiB buffers
// (explicitly avoiding io.Copy -> sendfile(2)), and verifies CRC32C while holding back the last
// chunk when VerifyChecksum is true.
func StreamSegments(ctx context.Context, store Store, w io.Writer, opts StreamOptions) (int64, error) {
	if len(opts.Segments) == 0 || opts.RangeEnd < opts.RangeStart {
		return 0, nil
	}

	if opts.Leases != nil {
		ids := make([]string, len(opts.Segments))
		for i, seg := range opts.Segments {
			ids[i] = seg.BlobID
		}
		release := opts.Leases.Acquire(ids)
		defer release()
	}

	bufPtr := readBufPool.Get().(*[]byte)
	buf := *bufPtr
	defer readBufPool.Put(bufPtr)

	// Hold-back buffer for full-GET bit-rot verification so the final chunk is only flushed after CRC32C matches.
	holdPtr := readBufPool.Get().(*[]byte)
	holdBuf := *holdPtr
	defer readBufPool.Put(holdPtr)

	var totalWritten int64
	var segStart int64

	for _, seg := range opts.Segments {
		segEnd := segStart + seg.Length - 1
		if seg.Length == 0 {
			continue
		}

		// Skip segments completely outside [RangeStart, RangeEnd] in O(1) without opening FD.
		if segEnd < opts.RangeStart {
			segStart += seg.Length
			continue
		}
		if segStart > opts.RangeEnd {
			break
		}

		if err := ctx.Err(); err != nil {
			return totalWritten, err
		}

		// Compute local slice [localStart, localEnd] within this segment.
		localStart := int64(0)
		if opts.RangeStart > segStart {
			localStart = opts.RangeStart - segStart
		}
		localEnd := seg.Length - 1
		if opts.RangeEnd < segEnd {
			localEnd = opts.RangeEnd - segStart
		}
		toRead := localEnd - localStart + 1
		verifyThisSegment := opts.VerifyChecksum && localStart == 0 && toRead == seg.Length

		n, err := streamOneSegment(ctx, store, w, seg, localStart, toRead, verifyThisSegment, buf, holdBuf)
		totalWritten += n
		if err != nil {
			return totalWritten, err
		}

		segStart += seg.Length
	}

	return totalWritten, nil
}

func streamOneSegment(
	ctx context.Context,
	store Store,
	w io.Writer,
	seg SegmentRef,
	localStart int64,
	toRead int64,
	verifyCRC bool,
	buf []byte,
	holdBuf []byte,
) (int64, error) {
	var (
		rc              io.ReadCloser
		err             error
		openedWithRange bool
	)
	if ro, ok := store.(RangeOpener); ok {
		rc, err = ro.OpenRange(ctx, seg.BlobID, localStart, toRead)
		openedWithRange = true
	} else {
		rc, err = store.Open(ctx, seg.BlobID)
	}
	if err != nil {
		return 0, err
	}
	defer rc.Close()

	if !openedWithRange && localStart > 0 {
		seeker, ok := rc.(io.ReadSeeker)
		if ok {
			if _, err := seeker.Seek(localStart, io.SeekStart); err != nil {
				return 0, fmt.Errorf("seek blob %s to %d: %w", seg.BlobID, localStart, err)
			}
		} else {
			if _, err := io.CopyN(io.Discard, rc, localStart); err != nil {
				return 0, fmt.Errorf("discard prefix of blob %s: %w", seg.BlobID, err)
			}
		}
	}

	var crcHash = crc32.New(readCastagnoli)
	var written int64
	var remaining = toRead
	var heldLen int

	for remaining > 0 {
		if err := ctx.Err(); err != nil {
			return written, err
		}

		want := len(buf)
		if int64(want) > remaining {
			want = int(remaining)
		}

		n, readErr := rc.Read(buf[:want])
		if n > 0 {
			remaining -= int64(n)
			if verifyCRC {
				_, _ = crcHash.Write(buf[:n])
				// Flush any previously held chunk now that we know it isn't the final chunk.
				if heldLen > 0 {
					nw, wErr := w.Write(holdBuf[:heldLen])
					written += int64(nw)
					if wErr != nil {
						return written, wErr
					}
				}
				copy(holdBuf[:n], buf[:n])
				heldLen = n
			} else {
				nw, wErr := w.Write(buf[:n])
				written += int64(nw)
				if wErr != nil {
					return written, wErr
				}
			}
		}

		if readErr == io.EOF {
			if remaining > 0 {
				return written, io.ErrUnexpectedEOF
			}
			break
		}
		if readErr != nil {
			return written, readErr
		}
	}

	if verifyCRC {
		if crcHash.Sum32() != seg.CRC32C {
			// Do NOT flush holdBuf: caller sees fewer bytes than Content-Length and aborts TCP.
			return written, fmt.Errorf("%w: blob=%s expected=%08x got=%08x", ErrChecksumMismatch, seg.BlobID, seg.CRC32C, crcHash.Sum32())
		}
		if heldLen > 0 {
			nw, wErr := w.Write(holdBuf[:heldLen])
			written += int64(nw)
			if wErr != nil {
				return written, wErr
			}
		}
	}

	return written, nil
}
