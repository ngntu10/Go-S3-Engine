package replicated

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/ngntu10/Go-S3-Engine/internal/blob"
	"github.com/ngntu10/Go-S3-Engine/internal/blob/grpcnode"
	"github.com/ngntu10/Go-S3-Engine/internal/blob/storagepb"
)

type repairKey struct {
	blobID    string
	targetIdx int
}

type repairJob struct {
	blobID    string
	targetIdx int
	attempt   int
}

// repairWorker executes Hinted Handoff and Read-Repair jobs asynchronously using a single
// background goroutine with bounded queue capacity, per-(blob,node) deduplication, and backoff.
type repairWorker struct {
	store      *Store
	ch         chan repairJob
	maxRetries int
	baseDelay  time.Duration

	mu      sync.Mutex
	pending map[repairKey]struct{}
}

func newRepairWorker(store *Store, queueSize, maxRetries int, baseDelay time.Duration) *repairWorker {
	return &repairWorker{
		store:      store,
		ch:         make(chan repairJob, queueSize),
		maxRetries: maxRetries,
		baseDelay:  baseDelay,
		pending:    make(map[repairKey]struct{}),
	}
}

func (w *repairWorker) enqueue(blobID string, targetIdx int) {
	key := repairKey{blobID: blobID, targetIdx: targetIdx}
	w.mu.Lock()
	if _, exists := w.pending[key]; exists {
		w.mu.Unlock()
		return
	}
	select {
	case w.ch <- repairJob{blobID: blobID, targetIdx: targetIdx}:
		w.pending[key] = struct{}{}
	default:
		w.store.logger.Warn("repair queue full, dropping hint",
			"blob_id", blobID,
			"target", w.store.nodes[targetIdx].addr,
		)
	}
	w.mu.Unlock()
}

func (w *repairWorker) clearPending(key repairKey) {
	w.mu.Lock()
	delete(w.pending, key)
	w.mu.Unlock()
}

func (w *repairWorker) run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case job := <-w.ch:
			w.handleJob(ctx, job)
		}
	}
}

func (w *repairWorker) handleJob(ctx context.Context, job repairJob) {
	key := repairKey{blobID: job.blobID, targetIdx: job.targetIdx}
	err := w.copyBlobToTarget(ctx, job.blobID, job.targetIdx)
	if err == nil {
		w.clearPending(key)
		return
	}
	if errors.Is(err, blob.ErrNotFound) {
		// All source replicas report NotFound (blob was garbage-collected); drop cleanly.
		w.clearPending(key)
		return
	}
	if ctx.Err() != nil {
		w.clearPending(key)
		return
	}

	nextAttempt := job.attempt + 1
	if nextAttempt >= w.maxRetries {
		w.clearPending(key)
		w.store.logger.Warn("repair job dropped after max retries",
			"blob_id", job.blobID,
			"target", w.store.nodes[job.targetIdx].addr,
			"attempts", nextAttempt,
			"error", err,
		)
		return
	}

	delay := w.baseDelay << job.attempt
	w.store.bgWG.Add(1)
	go func() {
		defer w.store.bgWG.Done()
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			w.clearPending(key)
			return
		case <-timer.C:
		}
		select {
		case w.ch <- repairJob{blobID: job.blobID, targetIdx: job.targetIdx, attempt: nextAttempt}:
		case <-ctx.Done():
			w.clearPending(key)
		default:
			w.clearPending(key)
			w.store.logger.Warn("repair queue full on retry, dropping hint",
				"blob_id", job.blobID,
				"target", w.store.nodes[job.targetIdx].addr,
			)
		}
	}()
}

// copyBlobToTarget streams blobID chunk-by-chunk from a healthy source replica into targetIdx.
func (w *repairWorker) copyBlobToTarget(ctx context.Context, blobID string, targetIdx int) error {
	srcStream, firstChunk, srcCancel, err := w.openSourceStream(ctx, blobID, targetIdx)
	if err != nil {
		return err
	}
	defer srcCancel()

	targetNode := w.store.nodes[targetIdx]
	putStream, err := targetNode.client.PutBlob(ctx)
	if err != nil {
		if grpcnode.IsUnavailable(err) {
			targetNode.markUnhealthy(w.store.nodeCooldown)
		}
		return grpcnode.FromGRPCError(err)
	}

	hdr := &storagepb.PutBlobRequest{
		Payload: &storagepb.PutBlobRequest_Header{
			Header: &storagepb.PutBlobHeader{
				BlobId:       blobID,
				RequestId:    "repair-" + blobID,
				ExpectedSize: -1,
			},
		},
	}
	if err := putStream.Send(hdr); err != nil {
		if _, recvErr := putStream.CloseAndRecv(); recvErr != nil {
			err = recvErr
		}
		if grpcnode.IsUnavailable(err) {
			targetNode.markUnhealthy(w.store.nodeCooldown)
		}
		return grpcnode.FromGRPCError(err)
	}

	if len(firstChunk) > 0 {
		req := &storagepb.PutBlobRequest{
			Payload: &storagepb.PutBlobRequest_Chunk{Chunk: firstChunk},
		}
		if err := putStream.Send(req); err != nil {
			if _, recvErr := putStream.CloseAndRecv(); recvErr != nil {
				err = recvErr
			}
			if grpcnode.IsUnavailable(err) {
				targetNode.markUnhealthy(w.store.nodeCooldown)
			}
			return grpcnode.FromGRPCError(err)
		}
	}

	if srcStream != nil {
		for {
			msg, recvErr := srcStream.Recv()
			if recvErr == io.EOF {
				break
			}
			if recvErr != nil {
				_, _ = putStream.CloseAndRecv()
				return grpcnode.FromGRPCError(recvErr)
			}
			if len(msg.GetData()) == 0 {
				continue
			}
			req := &storagepb.PutBlobRequest{
				Payload: &storagepb.PutBlobRequest_Chunk{Chunk: msg.GetData()},
			}
			if err := putStream.Send(req); err != nil {
				if _, closeErr := putStream.CloseAndRecv(); closeErr != nil {
					err = closeErr
				}
				if grpcnode.IsUnavailable(err) {
					targetNode.markUnhealthy(w.store.nodeCooldown)
				}
				return grpcnode.FromGRPCError(err)
			}
		}
	}

	if _, err := putStream.CloseAndRecv(); err != nil {
		if grpcnode.IsUnavailable(err) {
			targetNode.markUnhealthy(w.store.nodeCooldown)
		}
		return grpcnode.FromGRPCError(err)
	}

	targetNode.markHealthy()
	return nil
}

// openSourceStream locates a healthy replica != targetIdx holding blobID and pre-fetches the
// first chunk so caller can pipe it straight into PutBlob.
func (w *repairWorker) openSourceStream(
	ctx context.Context,
	blobID string,
	targetIdx int,
) (storagepb.StorageNode_GetBlobClient, []byte, context.CancelFunc, error) {
	otherCount := 0
	notFoundCount := 0
	var lastErr error

	for idx, node := range w.store.nodes {
		if idx == targetIdx {
			continue
		}
		otherCount++

		streamCtx, cancel := context.WithCancel(ctx)
		stream, err := node.client.GetBlob(streamCtx, &storagepb.GetBlobRequest{BlobId: blobID})
		if err != nil {
			cancel()
			if grpcnode.IsUnavailable(err) {
				node.markUnhealthy(w.store.nodeCooldown)
			}
			lastErr = grpcnode.FromGRPCError(err)
			continue
		}

		first, recvErr := stream.Recv()
		if recvErr == io.EOF {
			// Valid 0-byte blob.
			node.markHealthy()
			return nil, nil, cancel, nil
		}
		if recvErr != nil {
			cancel()
			mapped := grpcnode.FromGRPCError(recvErr)
			if errors.Is(mapped, blob.ErrNotFound) {
				notFoundCount++
			} else if grpcnode.IsUnavailable(recvErr) {
				node.markUnhealthy(w.store.nodeCooldown)
			}
			lastErr = mapped
			continue
		}

		node.markHealthy()
		return stream, first.GetData(), cancel, nil
	}

	if otherCount > 0 && notFoundCount == otherCount {
		return nil, nil, nil, blob.ErrNotFound
	}
	if lastErr != nil {
		return nil, nil, nil, fmt.Errorf("no healthy source replica for %s: %w", blobID, lastErr)
	}
	return nil, nil, nil, fmt.Errorf("no healthy source replica for %s", blobID)
}
