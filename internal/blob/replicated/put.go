package replicated

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/ngntu10/Go-S3-Engine/internal/blob"
	"github.com/ngntu10/Go-S3-Engine/internal/blob/grpcnode"
	"github.com/ngntu10/Go-S3-Engine/internal/blob/storagepb"
)

type nodePutResult struct {
	idx int
	res blob.WriteResult
	err error
}

// Put streams r to all N storage nodes in parallel using bounded per-node channels (64 KiB chunks)
// and returns as soon as W nodes confirm fsync+rename (Fast Quorum). Any lagging or failed node is
// handed off to the async repair worker (Hinted Handoff).
func (s *Store) Put(ctx context.Context, r io.Reader, opts blob.WriteOptions) (blob.WriteResult, error) {
	blobID := opts.BlobID
	if blobID == "" {
		var err error
		blobID, err = blob.NewUUIDv7()
		if err != nil {
			return blob.WriteResult{}, err
		}
	} else if err := blob.ValidateBlobID(blobID); err != nil {
		return blob.WriteResult{}, err
	}

	header := &storagepb.PutBlobHeader{
		BlobId:         blobID,
		RequestId:      opts.RequestID,
		ExpectedSize:   opts.ExpectedSize,
		MaxSize:        opts.MaxSize,
		ExpectedMd5:    opts.ExpectedMD5,
		ExpectedSha256: opts.ExpectedSHA256,
	}

	n := len(s.nodes)
	chs := make([]chan []byte, n)
	doneChs := make([]chan struct{}, n)
	cancels := make([]context.CancelFunc, n)
	active := make([]bool, n)
	resCh := make(chan nodePutResult, n)

	for i := 0; i < n; i++ {
		chs[i] = make(chan []byte, defaultNodeChanBuf)
		doneChs[i] = make(chan struct{})
		// Derive from store baseCtx (not request ctx) so a fast-quorum tail replica is not
		// canceled immediately when the HTTP handler returns 200 OK.
		nodeCtx, cancel := context.WithCancel(s.baseCtx)
		cancels[i] = cancel
		active[i] = true

		s.bgWG.Add(1)
		go func(idx int, nCtx context.Context, ch <-chan []byte, done chan struct{}) {
			defer s.bgWG.Done()
			defer close(done)
			res, err := putToNode(nCtx, s.nodes[idx].client, header, ch)
			resCh <- nodePutResult{idx: idx, res: res, err: err}
		}(i, nodeCtx, chs[i], doneChs[i])
	}

	cancelAll := func() {
		for i := 0; i < n; i++ {
			cancels[i]()
		}
	}
	closeActiveChannels := func() {
		for i := 0; i < n; i++ {
			if active[i] {
				close(chs[i])
				active[i] = false
			}
		}
	}

	// Stream chunks from r and fan out to all active node channels.
	readBuf := make([]byte, defaultChunkSize)
	activeCount := n
	var totalRead int64
	var streamAbortErr error

	for {
		if err := ctx.Err(); err != nil {
			streamAbortErr = err
			break
		}

		nr, readErr := r.Read(readBuf)
		if nr > 0 {
			if opts.OnChunkRead != nil {
				opts.OnChunkRead()
			}
			totalRead += int64(nr)
			if opts.MaxSize > 0 && totalRead > opts.MaxSize {
				streamAbortErr = blob.ErrEntityTooLarge
				break
			}

			// Immutable copy shared safely across all N node goroutines (bounded to 8*64 KiB live per node).
			chunk := make([]byte, nr)
			copy(chunk, readBuf[:nr])

			for i := 0; i < n; i++ {
				if !active[i] {
					continue
				}
				if !sendChunkToNode(ctx, chs[i], doneChs[i], chunk, activeCount > s.writeQuorum, s.chunkSendTimeout) {
					active[i] = false
					activeCount--
					cancels[i]()
					close(chs[i])
				}
			}
			if activeCount < s.writeQuorum {
				break
			}
		}

		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			streamAbortErr = readErr
			break
		}
	}

	if streamAbortErr != nil {
		cancelAll()
		closeActiveChannels()
		for i := 0; i < n; i++ {
			<-resCh
		}
		return blob.WriteResult{}, streamAbortErr
	}

	closeActiveChannels()

	// Collect responses until W ACKs are reached or all N nodes have reported.
	var (
		received    int
		acks        int
		firstOK     blob.WriteResult
		failedNodes []int
		nodeErrs    []error
		reported    = make([]bool, n)
	)

	for received < n && acks < s.writeQuorum {
		select {
		case res := <-resCh:
			received++
			reported[res.idx] = true
			if res.err == nil {
				s.nodes[res.idx].markHealthy()
				if acks == 0 {
					firstOK = res.res
				}
				acks++
			} else {
				if grpcnode.IsUnavailable(res.err) {
					s.nodes[res.idx].markUnhealthy(s.nodeCooldown)
				}
				failedNodes = append(failedNodes, res.idx)
				nodeErrs = append(nodeErrs, grpcnode.FromGRPCError(res.err))
			}
		case <-ctx.Done():
			cancelAll()
			for received < n {
				<-resCh
				received++
			}
			return blob.WriteResult{}, ctx.Err()
		}
	}

	if acks >= s.writeQuorum {
		// Enqueue Hinted Handoff for any replica that already failed.
		for _, idx := range failedNodes {
			s.repair.enqueue(blobID, idx)
		}

		if received < n {
			// Let remaining tail replica(s) finish in background; if they fail or time out,
			// enqueue Hinted Handoff without blocking the client response.
			remaining := n - received
			s.bgWG.Add(1)
			go func() {
				defer s.bgWG.Done()
				s.watchTailReplicas(blobID, remaining, resCh, reported, cancels)
			}()
		} else {
			cancelAll()
		}
		return firstOK, nil
	}

	// Quorum failed: cancel any remaining nodes and drain results cleanly.
	cancelAll()
	for received < n {
		res := <-resCh
		received++
		if res.err != nil {
			nodeErrs = append(nodeErrs, grpcnode.FromGRPCError(res.err))
		}
	}
	return blob.WriteResult{}, classifyPutError(nodeErrs, acks, n, s.writeQuorum)
}

func (s *Store) watchTailReplicas(
	blobID string,
	remaining int,
	resCh <-chan nodePutResult,
	reported []bool,
	cancels []context.CancelFunc,
) {
	timer := time.NewTimer(s.tailAckTimeout)
	defer timer.Stop()
	defer func() {
		for _, cancel := range cancels {
			cancel()
		}
	}()

	got := 0
	for got < remaining {
		select {
		case res := <-resCh:
			got++
			reported[res.idx] = true
			if res.err == nil {
				s.nodes[res.idx].markHealthy()
			} else {
				if grpcnode.IsUnavailable(res.err) {
					s.nodes[res.idx].markUnhealthy(s.nodeCooldown)
				}
				s.repair.enqueue(blobID, res.idx)
			}
		case <-timer.C:
			for idx, cancel := range cancels {
				if !reported[idx] {
					cancel()
				}
			}
			for got < remaining {
				res := <-resCh
				got++
				reported[res.idx] = true
				if res.err == nil {
					s.nodes[res.idx].markHealthy()
				} else {
					s.nodes[res.idx].markUnhealthy(s.nodeCooldown)
					s.repair.enqueue(blobID, res.idx)
				}
			}
			return
		case <-s.baseCtx.Done():
			for _, cancel := range cancels {
				cancel()
			}
			for got < remaining {
				<-resCh
				got++
			}
			return
		}
	}
}

func sendChunkToNode(
	ctx context.Context,
	ch chan<- []byte,
	done <-chan struct{},
	chunk []byte,
	canDropSlow bool,
	timeout time.Duration,
) bool {
	// Fast path: non-blocking send avoids allocating a timer on healthy nodes.
	select {
	case ch <- chunk:
		return true
	default:
	}

	if canDropSlow {
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		select {
		case ch <- chunk:
			return true
		case <-done:
			return false
		case <-timer.C:
			return false
		case <-ctx.Done():
			return false
		}
	}

	select {
	case ch <- chunk:
		return true
	case <-done:
		return false
	case <-ctx.Done():
		return false
	}
}

func putToNode(
	ctx context.Context,
	client storagepb.StorageNodeClient,
	header *storagepb.PutBlobHeader,
	chunks <-chan []byte,
) (blob.WriteResult, error) {
	stream, err := client.PutBlob(ctx)
	if err != nil {
		return blob.WriteResult{}, err
	}

	headerReq := &storagepb.PutBlobRequest{
		Payload: &storagepb.PutBlobRequest_Header{Header: header},
	}
	if err := stream.Send(headerReq); err != nil {
		// Try CloseAndRecv to surface the server's structured gRPC error if available.
		if _, recvErr := stream.CloseAndRecv(); recvErr != nil {
			return blob.WriteResult{}, recvErr
		}
		return blob.WriteResult{}, err
	}

	for chunk := range chunks {
		req := &storagepb.PutBlobRequest{
			Payload: &storagepb.PutBlobRequest_Chunk{Chunk: chunk},
		}
		if err := stream.Send(req); err != nil {
			if _, recvErr := stream.CloseAndRecv(); recvErr != nil {
				return blob.WriteResult{}, recvErr
			}
			return blob.WriteResult{}, err
		}
	}

	resp, err := stream.CloseAndRecv()
	if err != nil {
		return blob.WriteResult{}, err
	}
	return blob.WriteResult{
		BlobID:    resp.GetBlobId(),
		Size:      resp.GetSize(),
		MD5Hex:    resp.GetMd5Hex(),
		MD5Raw:    resp.GetMd5Raw(),
		SHA256Hex: resp.GetSha256Hex(),
		CRC32C:    resp.GetCrc32C(),
	}, nil
}

func classifyPutError(errs []error, acks, total, quorum int) error {
	// Client validation/integrity errors take precedence so the client receives HTTP 400 (not 503).
	for _, err := range errs {
		switch {
		case errors.Is(err, blob.ErrBadDigest),
			errors.Is(err, blob.ErrContentSHA256Mismatch),
			errors.Is(err, blob.ErrIncompleteBody),
			errors.Is(err, blob.ErrEntityTooLarge),
			errors.Is(err, blob.ErrInvalidBlobID):
			return err
		}
	}
	for _, err := range errs {
		if errors.Is(err, blob.ErrInsufficientSpace) {
			return err
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("%w: write quorum not met (%d/%d ACKs, need %d): %v", blob.ErrUnavailable, acks, total, quorum, errs[0])
	}
	return fmt.Errorf("%w: write quorum not met (%d/%d ACKs, need %d)", blob.ErrUnavailable, acks, total, quorum)
}
