package replicated

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/ngntu10/Go-S3-Engine/internal/blob"
	"github.com/ngntu10/Go-S3-Engine/internal/blob/grpcnode"
	"github.com/ngntu10/Go-S3-Engine/internal/blob/storagepb"
)

// Open opens an immutable blob from R=1 storage node with automatic Read Fallback and Read-Repair.
func (s *Store) Open(ctx context.Context, blobID string) (io.ReadCloser, error) {
	return s.OpenRange(ctx, blobID, 0, 0)
}

// OpenRange streams [offset, offset+length) from R=1 storage node (seeking server-side on disk).
// Pre-fetches the first gRPC chunk so NotFound / Unavailable triggers immediate fallback to the
// next replica before returning io.ReadCloser to the caller.
func (s *Store) OpenRange(ctx context.Context, blobID string, offset, length int64) (io.ReadCloser, error) {
	if err := blob.ValidateBlobID(blobID); err != nil {
		return nil, err
	}

	order := s.orderedNodeIndices()
	var (
		missingNodes  []int
		notFoundCount int
		lastErr       error
	)

	for _, idx := range order {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		node := s.nodes[idx]
		streamCtx, cancel := context.WithCancel(ctx)
		stream, err := node.client.GetBlob(streamCtx, &storagepb.GetBlobRequest{
			BlobId: blobID,
			Offset: offset,
			Length: length,
		})
		if err != nil {
			cancel()
			if grpcnode.IsUnavailable(err) {
				node.markUnhealthy(s.nodeCooldown)
			}
			lastErr = grpcnode.FromGRPCError(err)
			continue
		}

		first, recvErr := stream.Recv()
		if recvErr == io.EOF {
			cancel()
			node.markHealthy()
			for _, missingIdx := range missingNodes {
				s.repair.enqueue(blobID, missingIdx)
			}
			return io.NopCloser(bytes.NewReader(nil)), nil
		}
		if recvErr != nil {
			cancel()
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			mapped := grpcnode.FromGRPCError(recvErr)
			if errors.Is(mapped, blob.ErrNotFound) {
				node.markHealthy()
				missingNodes = append(missingNodes, idx)
				notFoundCount++
			} else if grpcnode.IsUnavailable(recvErr) {
				node.markUnhealthy(s.nodeCooldown)
			}
			lastErr = mapped
			continue
		}

		// First chunk received: node holds the blob.
		node.markHealthy()
		for _, missingIdx := range missingNodes {
			s.repair.enqueue(blobID, missingIdx)
		}
		return &grpcChunkReader{
			stream:  stream,
			cancel:  cancel,
			pending: first.GetData(),
		}, nil
	}

	if notFoundCount == len(s.nodes) {
		return nil, blob.ErrNotFound
	}
	if lastErr != nil {
		return nil, fmt.Errorf("%w: open %s failed across all %d nodes: %v", blob.ErrUnavailable, blobID, len(s.nodes), lastErr)
	}
	return nil, fmt.Errorf("%w: open %s failed across all %d nodes", blob.ErrUnavailable, blobID, len(s.nodes))
}

type grpcChunkReader struct {
	stream  storagepb.StorageNode_GetBlobClient
	cancel  context.CancelFunc
	pending []byte
	eof     bool
}

func (r *grpcChunkReader) Read(p []byte) (int, error) {
	if len(r.pending) > 0 {
		n := copy(p, r.pending)
		r.pending = r.pending[n:]
		return n, nil
	}
	if r.eof {
		return 0, io.EOF
	}

	for {
		msg, err := r.stream.Recv()
		if err == io.EOF {
			r.eof = true
			return 0, io.EOF
		}
		if err != nil {
			return 0, grpcnode.FromGRPCError(err)
		}
		data := msg.GetData()
		if len(data) == 0 {
			continue
		}
		n := copy(p, data)
		if n < len(data) {
			r.pending = data[n:]
		}
		return n, nil
	}
}

func (r *grpcChunkReader) Close() error {
	r.cancel()
	return nil
}
