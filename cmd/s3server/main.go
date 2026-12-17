package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ngntu10/Go-S3-Engine/internal/auth"
	"github.com/ngntu10/Go-S3-Engine/internal/blob"
	"github.com/ngntu10/Go-S3-Engine/internal/blob/localfs"
	"github.com/ngntu10/Go-S3-Engine/internal/blob/replicated"
	"github.com/ngntu10/Go-S3-Engine/internal/metadata/postgres"
	"github.com/ngntu10/Go-S3-Engine/internal/observability"
	"github.com/ngntu10/Go-S3-Engine/internal/protocol"
	"github.com/ngntu10/Go-S3-Engine/internal/service"
	"github.com/ngntu10/Go-S3-Engine/internal/workers"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	cfg, err := loadConfig()
	if err != nil {
		logger.Error("load config failed", "err", err)
		os.Exit(1)
	}

	rootCtx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopSignals()

	// 1. BlobStore (localfs or replicated gRPC quorum)
	var (
		blobStore      blob.Store
		closeBlobStore func() error
	)
	switch cfg.BlobMode {
	case "local":
		blobCfg := localfs.Config{
			DataDir:        cfg.DataDir,
			MinFreePercent: cfg.DiskMinFreePercent,
		}
		localStore, err := localfs.New(blobCfg)
		if err != nil {
			logger.Error("init localfs failed", "err", err)
			os.Exit(1)
		}
		blobStore = localStore
	case "replicated":
		repCfg := replicated.Config{
			Addrs:       cfg.StorageNodes,
			WriteQuorum: cfg.WriteQuorum,
			Logger:      logger,
		}
		repStore, err := replicated.New(repCfg)
		if err != nil {
			logger.Error("init replicated blob store failed", "err", err)
			os.Exit(1)
		}
		blobStore = repStore
		closeBlobStore = repStore.Close
	}

	// 2. MetadataStore (PostgreSQL pgxpool)
	pgCfg := postgres.Config{
		DatabaseURL: cfg.DatabaseURL,
	}
	metaStore, err := postgres.New(rootCtx, pgCfg)
	if err != nil {
		logger.Error("init postgres failed", "err", err)
		os.Exit(1)
	}
	defer metaStore.Close()

	// 3. Auth (AES-256-GCM encrypted credentials + SigV4 verifier)
	secretCipher, err := auth.NewSecretCipher(cfg.MasterKey)
	if err != nil {
		logger.Error("init secret cipher failed", "err", err)
		os.Exit(1)
	}
	credStore := auth.NewEncryptedMemoryStore(secretCipher)
	if err := credStore.Put(cfg.RootAccessKey, cfg.RootSecretKey); err != nil {
		logger.Error("store root credential failed", "err", err)
		os.Exit(1)
	}
	for k, v := range cfg.ExtraUsers {
		if err := credStore.Put(k, v); err != nil {
			logger.Error("store extra credential failed", "access_key", k, "err", err)
			os.Exit(1)
		}
	}
	verifier := &auth.Verifier{
		Creds:  credStore,
		Region: cfg.Region,
	}

	// 4. Active-Reader Lease Registry & Service
	leases := blob.NewLeaseRegistry()
	svcCfg := service.Config{
		MaxObjectSize:        cfg.MaxObjectSize,
		MaxConcurrentUploads: cfg.MaxConcurrentUploads,
		GCGrace:              cfg.GCGrace,
		TokenHMACKey:         cfg.TokenHMACKey,
	}
	objSvc := service.New(blobStore, metaStore, leases, svcCfg)

	// 5. Observability (Prometheus metrics + periodic collector)
	metrics := observability.NewMetrics()
	stopCollector := metrics.StartCollector(rootCtx, blobStore, metaStore, metaStore.Pool(), 5*time.Second)

	// 6. Background Workers: run StartupCleanup synchronously BEFORE accepting HTTP traffic.
	workerCfg := workers.Config{
		GCInterval:         cfg.GCInterval,
		OrphanInterval:     cfg.OrphanInterval,
		OrphanMinAge:       cfg.OrphanMinAge,
		JanitorInterval:    cfg.MultipartJanitorInt,
		MultipartMaxAge:    cfg.MultipartMaxAge,
		MultipartRetention: cfg.MultipartRetention,
		GCGrace:            cfg.GCGrace,
		OnOrphanDeleted: func(n int) {
			metrics.OrphansDeleted.Add(float64(n))
		},
	}
	workerMgr := workers.NewManager(blobStore, metaStore, leases, logger, workerCfg)
	if err := workerMgr.StartupCleanup(rootCtx); err != nil {
		logger.Error("startup tmp cleanup failed", "err", err)
		os.Exit(1)
	}
	stopWorkers := workerMgr.Start(rootCtx)

	// 7. S3 HTTP Server (:9000) — custom root http.Handler, NO global ReadTimeout/WriteTimeout!
	s3Handler := protocol.NewHandler(verifier, objSvc, logger, metrics.ProtocolHooks())
	s3Server := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           s3Handler,
		ReadHeaderTimeout: 10 * time.Second,
	}

	// 8. Internal Metrics & Health Server (:9091)
	metricsMux := http.NewServeMux()
	metricsMux.Handle("/metrics", metrics.Handler())
	metricsMux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	metricsServer := &http.Server{
		Addr:              cfg.MetricsAddr,
		Handler:           metricsMux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 2)
	go func() {
		logger.Info("s3server listening",
			"addr", cfg.ListenAddr,
			"region", cfg.Region,
			"blob_mode", cfg.BlobMode,
			"data_dir", cfg.DataDir,
			"storage_nodes", cfg.StorageNodes,
		)
		if err := s3Server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()
	go func() {
		logger.Info("metrics server listening", "addr", cfg.MetricsAddr)
		if err := metricsServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case <-rootCtx.Done():
		logger.Info("shutdown signal received")
	case err := <-errCh:
		logger.Error("http server exited unexpectedly", "err", err)
	}

	// Ordered Graceful Shutdown: S3 HTTP -> Background Workers -> Collector -> Metrics HTTP -> BlobStore -> DB pool (defer).
	shutCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := s3Server.Shutdown(shutCtx); err != nil {
		logger.Error("s3 server shutdown error", "err", err)
	}
	stopWorkers()
	stopCollector()
	_ = metricsServer.Shutdown(shutCtx)
	if closeBlobStore != nil {
		if err := closeBlobStore(); err != nil {
			logger.Error("blob store close error", "err", err)
		}
	}
	logger.Info("s3server stopped cleanly")
}
