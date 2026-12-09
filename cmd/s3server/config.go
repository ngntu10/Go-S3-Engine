package main

import (
	"encoding/hex"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type appConfig struct {
	ListenAddr              string
	MetricsAddr             string
	Region                  string
	DataDir                 string
	DatabaseURL             string
	MaxObjectSize           int64
	MaxConcurrentUploads    int
	DiskMinFreePercent      float64
	MasterKey               []byte
	RootAccessKey           string
	RootSecretKey           string
	ExtraUsers              map[string]string
	TokenHMACKey            []byte
	GCGrace                 time.Duration
	GCInterval              time.Duration
	OrphanInterval          time.Duration
	OrphanMinAge            time.Duration
	MultipartJanitorInt     time.Duration
	MultipartMaxAge         time.Duration
	MultipartRetention      time.Duration
}

func loadConfig() (appConfig, error) {
	masterHex := envOrDefault("S3_MASTER_KEY", "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
	masterKey, err := hex.DecodeString(masterHex)
	if err != nil || len(masterKey) != 32 {
		return appConfig{}, fmt.Errorf("S3_MASTER_KEY must be 64 hex chars (32 bytes)")
	}

	cfg := appConfig{
		ListenAddr:           envOrDefault("S3_LISTEN_ADDR", ":9000"),
		MetricsAddr:          envOrDefault("S3_METRICS_ADDR", ":9091"),
		Region:               envOrDefault("S3_REGION", "us-east-1"),
		DataDir:              envOrDefault("S3_DATA_DIR", "./data"),
		DatabaseURL:          envOrDefault("DATABASE_URL", "postgres://s3engine:s3engine@localhost:5432/s3engine?sslmode=disable"),
		MaxObjectSize:        envInt64("S3_MAX_OBJECT_SIZE", 50*1024*1024*1024),
		MaxConcurrentUploads: envInt("S3_MAX_CONCURRENT_UPLOADS", 128),
		DiskMinFreePercent:   envFloat64("S3_DISK_MIN_FREE_PERCENT", 5.0),
		MasterKey:            masterKey,
		RootAccessKey:        envOrDefault("S3_ROOT_ACCESS_KEY", "minioadmin"),
		RootSecretKey:        envOrDefault("S3_ROOT_SECRET_KEY", "minioadmin"),
		ExtraUsers:           parseExtraUsers(os.Getenv("S3_USERS")),
		TokenHMACKey:         []byte(envOrDefault("S3_TOKEN_HMAC_KEY", "dev-continuation-token-hmac-key-change-in-prod")),
		GCGrace:              envDuration("S3_GC_GRACE_PERIOD", 15*time.Minute),
		GCInterval:           envDuration("S3_GC_INTERVAL", 10*time.Second),
		OrphanInterval:       envDuration("S3_ORPHAN_INTERVAL", 1*time.Hour),
		OrphanMinAge:         envDuration("S3_ORPHAN_MIN_AGE", 2*time.Hour),
		MultipartJanitorInt:  envDuration("S3_MULTIPART_JANITOR_INTERVAL", 1*time.Hour),
		MultipartMaxAge:      envDuration("S3_MULTIPART_MAX_AGE", 168*time.Hour),
		MultipartRetention:   envDuration("S3_MULTIPART_RETENTION", 24*time.Hour),
	}
	return cfg, nil
}

func parseExtraUsers(raw string) map[string]string {
	out := make(map[string]string)
	for _, entry := range strings.Split(raw, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		k, v, ok := strings.Cut(entry, ":")
		if ok && strings.TrimSpace(k) != "" && strings.TrimSpace(v) != "" {
			out[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
	}
	return out
}

func envOrDefault(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func envInt64(key string, def int64) int64 {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			return n
		}
	}
	return def
}

func envFloat64(key string, def float64) float64 {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
	}
	return def
}

func envDuration(key string, def time.Duration) time.Duration {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}
