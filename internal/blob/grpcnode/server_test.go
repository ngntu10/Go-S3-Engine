package grpcnode

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/ngntu10/Go-S3-Engine/internal/blob"
	"github.com/ngntu10/Go-S3-Engine/internal/blob/localfs"
	"github.com/ngntu10/Go-S3-Engine/internal/blob/storagepb"
)

func TestStorageNode_MainGRPCFlows(t *testing.T) {
	ctx := context.Background()

	localCfg := localfs.Config{DataDir: t.TempDir()}
	localStore, err := localfs.New(localCfg)
	if err != nil {
		t.Fatalf("localfs.New: %v", err)
	}

	lis := bufconn.Listen(1024 * 1024)
	grpcSrv := grpc.NewServer()
	storagepb.RegisterStorageNodeServer(grpcSrv, NewServer(localStore))
	go func() {
		_ = grpcSrv.Serve(lis)
	}()
	t.Cleanup(func() {
		grpcSrv.Stop()
		_ = lis.Close()
	})

	dialer := func(ctx context.Context, _ string) (net.Conn, error) {
		return lis.DialContext(ctx)
	}
	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(dialer),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	client := storagepb.NewStorageNodeClient(conn)

	// 1. DiskUsage & CheckWatermark
	usage, err := client.DiskUsage(ctx, &storagepb.DiskUsageRequest{})
	if err != nil || usage.GetTotalBytes() == 0 {
		t.Fatalf("DiskUsage: resp=%v err=%v", usage, err)
	}
	if _, err := client.CheckWatermark(ctx, &storagepb.CheckWatermarkRequest{IncomingSize: 1024}); err != nil {
		t.Fatalf("CheckWatermark(1024): %v", err)
	}

	// 2. PutBlob streaming (95 KiB across multiple chunks with Gateway-assigned UUIDv7)
	payload := bytes.Repeat([]byte("grpc-storage-node-"), 5400) // ~97 KiB
	sumMD5 := md5.Sum(payload)
	sumSHA := sha256.Sum256(payload)
	blobID, err := blob.NewUUIDv7()
	if err != nil {
		t.Fatalf("NewUUIDv7: %v", err)
	}

	putStream, err := client.PutBlob(ctx)
	if err != nil {
		t.Fatalf("PutBlob open: %v", err)
	}
	headerReq := &storagepb.PutBlobRequest{
		Payload: &storagepb.PutBlobRequest_Header{
			Header: &storagepb.PutBlobHeader{
				BlobId:         blobID,
				RequestId:      "req-grpc-1",
				ExpectedSize:   int64(len(payload)),
				ExpectedMd5:    hex.EncodeToString(sumMD5[:]),
				ExpectedSha256: hex.EncodeToString(sumSHA[:]),
			},
		},
	}
	if err := putStream.Send(headerReq); err != nil {
		t.Fatalf("PutBlob send header: %v", err)
	}
	for off := 0; off < len(payload); off += 32 * 1024 {
		end := off + 32*1024
		if end > len(payload) {
			end = len(payload)
		}
		chunkReq := &storagepb.PutBlobRequest{
			Payload: &storagepb.PutBlobRequest_Chunk{Chunk: payload[off:end]},
		}
		if err := putStream.Send(chunkReq); err != nil {
			t.Fatalf("PutBlob send chunk: %v", err)
		}
	}
	putResp, err := putStream.CloseAndRecv()
	if err != nil {
		t.Fatalf("PutBlob CloseAndRecv: %v", err)
	}
	if putResp.GetBlobId() != blobID || putResp.GetSize() != int64(len(payload)) {
		t.Fatalf("PutBlob mismatch: got id=%s size=%d", putResp.GetBlobId(), putResp.GetSize())
	}

	// 3. GetBlob full stream & Range stream (offset=1000, length=2048)
	getFullReq := &storagepb.GetBlobRequest{BlobId: blobID}
	fullBytes := readAllChunks(t, client, ctx, getFullReq)
	if !bytes.Equal(fullBytes, payload) {
		t.Fatalf("GetBlob full mismatch: got %d bytes want %d", len(fullBytes), len(payload))
	}

	getRangeReq := &storagepb.GetBlobRequest{BlobId: blobID, Offset: 1000, Length: 2048}
	rangeBytes := readAllChunks(t, client, ctx, getRangeReq)
	if !bytes.Equal(rangeBytes, payload[1000:3048]) {
		t.Fatalf("GetBlob range mismatch: got %d bytes", len(rangeBytes))
	}

	// 4. ListBlobs finds the committed blob
	listStream, err := client.ListBlobs(ctx, &storagepb.ListBlobsRequest{})
	if err != nil {
		t.Fatalf("ListBlobs: %v", err)
	}
	found := 0
	for {
		entry, err := listStream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("ListBlobs recv: %v", err)
		}
		if entry.GetBlobId() == blobID && entry.GetSize() == int64(len(payload)) {
			found++
		}
	}
	if found != 1 {
		t.Fatalf("expected 1 listed blob, got %d", found)
	}

	// 5. DeleteBlob idempotent + NotFound error round-trip via FromGRPCError
	delReq := &storagepb.DeleteBlobRequest{BlobId: blobID}
	if _, err := client.DeleteBlob(ctx, delReq); err != nil {
		t.Fatalf("DeleteBlob #1: %v", err)
	}
	if _, err := client.DeleteBlob(ctx, delReq); err != nil {
		t.Fatalf("DeleteBlob #2 (idempotent): %v", err)
	}

	missingStream, err := client.GetBlob(ctx, &storagepb.GetBlobRequest{BlobId: blobID})
	if err != nil {
		t.Fatalf("GetBlob open missing: %v", err)
	}
	_, recvErr := missingStream.Recv()
	if !errors.Is(FromGRPCError(recvErr), blob.ErrNotFound) {
		t.Fatalf("expected blob.ErrNotFound after delete, got %v", recvErr)
	}
}

func readAllChunks(t *testing.T, client storagepb.StorageNodeClient, ctx context.Context, req *storagepb.GetBlobRequest) []byte {
	t.Helper()
	stream, err := client.GetBlob(ctx, req)
	if err != nil {
		t.Fatalf("GetBlob: %v", err)
	}
	var out bytes.Buffer
	for {
		chunk, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("GetBlob recv: %v", err)
		}
		out.Write(chunk.GetData())
	}
	return out.Bytes()
}
