package grpcnode

import (
	"context"
	"io"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ngntu10/Go-S3-Engine/internal/blob"
	"github.com/ngntu10/Go-S3-Engine/internal/blob/localfs"
	"github.com/ngntu10/Go-S3-Engine/internal/blob/storagepb"
)

const streamChunkSize = 64 * 1024

var sendBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, streamChunkSize)
		return &b
	},
}

// Server exposes a node-local localfs.Store over the StorageNode gRPC service.
type Server struct {
	storagepb.UnimplementedStorageNodeServer
	store *localfs.Store
}

// NewServer creates a gRPC StorageNode server backed by store.
func NewServer(store *localfs.Store) *Server {
	return &Server{store: store}
}

// PutBlob receives PutBlobHeader followed by raw data chunks and streams them directly
// into localfs.Store.Put without buffering the payload in heap.
func (s *Server) PutBlob(stream grpc.ClientStreamingServer[storagepb.PutBlobRequest, storagepb.PutBlobResponse]) error {
	first, err := stream.Recv()
	if err != nil {
		if err == io.EOF {
			return status.Error(codes.InvalidArgument, "missing PutBlobHeader")
		}
		return ToGRPCError(err)
	}

	hdr := first.GetHeader()
	if hdr == nil {
		return status.Error(codes.InvalidArgument, "first PutBlob message must contain header")
	}

	writeOpts := blob.WriteOptions{
		BlobID:         hdr.GetBlobId(),
		RequestID:      hdr.GetRequestId(),
		ExpectedSize:   hdr.GetExpectedSize(),
		MaxSize:        hdr.GetMaxSize(),
		ExpectedMD5:    hdr.GetExpectedMd5(),
		ExpectedSHA256: hdr.GetExpectedSha256(),
	}
	reader := &streamChunkReader{stream: stream}

	res, err := s.store.Put(stream.Context(), reader, writeOpts)
	if err != nil {
		return ToGRPCError(err)
	}

	resp := &storagepb.PutBlobResponse{
		BlobId:    res.BlobID,
		Size:      res.Size,
		Md5Hex:    res.MD5Hex,
		Md5Raw:    res.MD5Raw,
		Sha256Hex: res.SHA256Hex,
		Crc32C:    res.CRC32C,
	}
	return stream.SendAndClose(resp)
}

// GetBlob seeks locally on disk via localfs.Store.OpenRange and streams 64 KiB chunks.
func (s *Server) GetBlob(req *storagepb.GetBlobRequest, stream grpc.ServerStreamingServer[storagepb.GetBlobChunk]) error {
	if req.GetOffset() < 0 || req.GetLength() < 0 {
		return status.Error(codes.InvalidArgument, "offset and length must be non-negative")
	}

	rc, err := s.store.OpenRange(stream.Context(), req.GetBlobId(), req.GetOffset(), req.GetLength())
	if err != nil {
		return ToGRPCError(err)
	}
	defer rc.Close()

	bufPtr := sendBufPool.Get().(*[]byte)
	buf := *bufPtr
	defer sendBufPool.Put(bufPtr)

	for {
		if err := stream.Context().Err(); err != nil {
			return ToGRPCError(err)
		}

		n, readErr := rc.Read(buf)
		if n > 0 {
			chunk := &storagepb.GetBlobChunk{Data: buf[:n]}
			if err := stream.Send(chunk); err != nil {
				return ToGRPCError(err)
			}
		}
		if readErr == io.EOF {
			return nil
		}
		if readErr != nil {
			return ToGRPCError(readErr)
		}
	}
}

// DeleteBlob removes a blob idempotently from the local filesystem.
func (s *Server) DeleteBlob(ctx context.Context, req *storagepb.DeleteBlobRequest) (*storagepb.DeleteBlobResponse, error) {
	if err := s.store.Delete(ctx, req.GetBlobId()); err != nil {
		return nil, ToGRPCError(err)
	}
	return &storagepb.DeleteBlobResponse{}, nil
}

// DiskUsage returns node-local filesystem capacity and temporary upload byte footprint.
func (s *Server) DiskUsage(ctx context.Context, _ *storagepb.DiskUsageRequest) (*storagepb.DiskUsageResponse, error) {
	stats, err := s.store.DiskUsage(ctx)
	if err != nil {
		return nil, ToGRPCError(err)
	}
	return &storagepb.DiskUsageResponse{
		TotalBytes: stats.TotalBytes,
		FreeBytes:  stats.FreeBytes,
		TmpBytes:   stats.TmpBytes,
	}, nil
}

// CheckWatermark enforces free-space admission checks before a replicated upload begins.
func (s *Server) CheckWatermark(ctx context.Context, req *storagepb.CheckWatermarkRequest) (*storagepb.CheckWatermarkResponse, error) {
	if err := s.store.CheckWatermark(ctx, req.GetIncomingSize()); err != nil {
		return nil, ToGRPCError(err)
	}
	return &storagepb.CheckWatermarkResponse{}, nil
}

// CleanupTmp removes leftover temporary files on this storage node.
func (s *Server) CleanupTmp(ctx context.Context, _ *storagepb.CleanupTmpRequest) (*storagepb.CleanupTmpResponse, error) {
	removed, err := s.store.CleanupTmp(ctx)
	if err != nil {
		return nil, ToGRPCError(err)
	}
	return &storagepb.CleanupTmpResponse{RemovedFiles: int32(removed)}, nil
}

// ListBlobs streams metadata for every committed blob on this node for orphan scanning.
func (s *Server) ListBlobs(_ *storagepb.ListBlobsRequest, stream grpc.ServerStreamingServer[storagepb.BlobMetaEntry]) error {
	err := s.store.WalkBlobs(stream.Context(), func(m blob.BlobMeta) error {
		entry := &storagepb.BlobMetaEntry{
			BlobId:          m.BlobID,
			Size:            m.Size,
			ModTimeUnixNano: m.ModTime.UnixNano(),
		}
		return stream.Send(entry)
	})
	if err != nil {
		return ToGRPCError(err)
	}
	return nil
}

// streamChunkReader adapts a gRPC PutBlob client stream directly to io.Reader
// with zero extra goroutines and bounded per-chunk memory.
type streamChunkReader struct {
	stream  grpc.ClientStreamingServer[storagepb.PutBlobRequest, storagepb.PutBlobResponse]
	pending []byte
	eof     bool
}

func (r *streamChunkReader) Read(p []byte) (int, error) {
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
			return 0, err
		}

		payload, ok := msg.Payload.(*storagepb.PutBlobRequest_Chunk)
		if !ok {
			return 0, status.Error(codes.InvalidArgument, "unexpected non-chunk message after PutBlobHeader")
		}
		if len(payload.Chunk) == 0 {
			continue
		}

		n := copy(p, payload.Chunk)
		if n < len(payload.Chunk) {
			r.pending = payload.Chunk[n:]
		}
		return n, nil
	}
}
