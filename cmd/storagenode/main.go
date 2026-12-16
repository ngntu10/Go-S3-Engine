package main

import (
	"context"
	"flag"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"github.com/ngntu10/Go-S3-Engine/internal/blob/grpcnode"
	"github.com/ngntu10/Go-S3-Engine/internal/blob/localfs"
	"github.com/ngntu10/Go-S3-Engine/internal/blob/storagepb"
)

const maxGRPCMsgBytes = 4 * 1024 * 1024 // 4 MiB ceiling (chunks are 64 KiB)

func main() {
	listenAddr := flag.String("listen", envOrDefault("STORAGE_LISTEN_ADDR", ":9101"), "gRPC listen address")
	dataDir := flag.String("data-dir", envOrDefault("STORAGE_DATA_DIR", "./data/node-1"), "local blob storage directory")
	minFreePct := flag.Float64("min-free-percent", envFloat("STORAGE_MIN_FREE_PERCENT", 5.0), "minimum free disk watermark percentage")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	localCfg := localfs.Config{
		DataDir:        *dataDir,
		MinFreePercent: *minFreePct,
	}
	store, err := localfs.New(localCfg)
	if err != nil {
		logger.Error("init localfs failed", "data_dir", *dataDir, "err", err)
		os.Exit(1)
	}

	// Wipe residual tmp/ files from any prior crash BEFORE accepting gRPC traffic.
	removed, err := store.CleanupTmp(context.Background())
	if err != nil {
		logger.Error("startup tmp cleanup failed", "err", err)
		os.Exit(1)
	}
	logger.Info("startup tmp cleanup complete", "data_dir", *dataDir, "removed_files", removed)

	lis, err := net.Listen("tcp", *listenAddr)
	if err != nil {
		logger.Error("listen failed", "addr", *listenAddr, "err", err)
		os.Exit(1)
	}

	grpcServer := grpc.NewServer(
		grpc.MaxRecvMsgSize(maxGRPCMsgBytes),
		grpc.MaxSendMsgSize(maxGRPCMsgBytes),
	)
	nodeSrv := grpcnode.NewServer(store)
	storagepb.RegisterStorageNodeServer(grpcServer, nodeSrv)

	sigCtx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopSignals()

	errCh := make(chan error, 1)
	go func() {
		logger.Info("storagenode listening", "addr", *listenAddr, "data_dir", *dataDir)
		if err := grpcServer.Serve(lis); err != nil {
			errCh <- err
		}
	}()

	select {
	case <-sigCtx.Done():
		logger.Info("shutdown signal received")
	case err := <-errCh:
		logger.Error("grpc server exited unexpectedly", "err", err)
	}

	// Graceful stop with a 15-second hard fallback so hung clients cannot block shutdown forever.
	stopped := make(chan struct{})
	go func() {
		grpcServer.GracefulStop()
		close(stopped)
	}()

	select {
	case <-stopped:
		logger.Info("storagenode stopped cleanly")
	case <-time.After(15 * time.Second):
		logger.Warn("graceful stop timed out; forcing immediate stop")
		grpcServer.Stop()
	}
}

func envOrDefault(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func envFloat(key string, def float64) float64 {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
	}
	return def
}
