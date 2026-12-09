package observability

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/ngntu10/Go-S3-Engine/internal/blob"
	"github.com/ngntu10/Go-S3-Engine/internal/metadata"
	"github.com/ngntu10/Go-S3-Engine/internal/protocol"
)

// Metrics owns the dedicated Prometheus registry and all RED + storage/GC/DB metrics.
type Metrics struct {
	Registry *prometheus.Registry

	RequestDuration  *prometheus.HistogramVec
	BytesTotal       *prometheus.CounterVec
	AuthFailures     *prometheus.CounterVec
	ChecksumMismatch prometheus.Counter
	OrphansDeleted   prometheus.Counter

	DiskFreeBytes prometheus.Gauge
	TmpBytes      prometheus.Gauge
	GCQueueDepth  prometheus.Gauge
	GCOldestAge   prometheus.Gauge

	PGPoolAcquired prometheus.Gauge
	PGPoolIdle     prometheus.Gauge
	PGPoolTotal    prometheus.Gauge
}

// NewMetrics registers all Go-S3-Engine Prometheus metrics on a dedicated registry.
func NewMetrics() *Metrics {
	reg := prometheus.NewRegistry()
	m := &Metrics{
		Registry: reg,
		RequestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "s3_requests_seconds",
			Help:    "S3 request latency in seconds partitioned by operation and HTTP status.",
			Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30},
		}, []string{"op", "status"}),
		BytesTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "s3_bytes_total",
			Help: "Total S3 payload bytes transferred (ingress/egress).",
		}, []string{"direction"}),
		AuthFailures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "auth_failures_total",
			Help: "Total SigV4 authentication failures by reason.",
		}, []string{"reason"}),
		ChecksumMismatch: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "checksum_mismatch_total",
			Help: "Total CRC32C bit-rot checksum mismatches detected during streaming GET.",
		}),
		OrphansDeleted: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "orphans_deleted_total",
			Help: "Total unreferenced orphan blobs deleted by Orphan Scanner.",
		}),
		DiskFreeBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "disk_free_bytes",
			Help: "Available bytes on blob storage filesystem.",
		}),
		TmpBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "tmp_bytes",
			Help: "Total bytes currently residing in /data/tmp.",
		}),
		GCQueueDepth: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gc_queue_depth",
			Help: "Number of blobs waiting in gc_queue.",
		}),
		GCOldestAge: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gc_oldest_age_seconds",
			Help: "Age in seconds past not_before of the oldest entry in gc_queue.",
		}),
		PGPoolAcquired: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "pgxpool_acquired_conns",
			Help: "Currently acquired connections in pgxpool.",
		}),
		PGPoolIdle: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "pgxpool_idle_conns",
			Help: "Currently idle connections in pgxpool.",
		}),
		PGPoolTotal: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "pgxpool_total_conns",
			Help: "Total open connections in pgxpool.",
		}),
	}

	reg.MustRegister(
		m.RequestDuration,
		m.BytesTotal,
		m.AuthFailures,
		m.ChecksumMismatch,
		m.OrphansDeleted,
		m.DiskFreeBytes,
		m.TmpBytes,
		m.GCQueueDepth,
		m.GCOldestAge,
		m.PGPoolAcquired,
		m.PGPoolIdle,
		m.PGPoolTotal,
	)
	return m
}

// Handler returns the Prometheus HTTP /metrics handler.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
}

// ProtocolHooks wires Prometheus counters/histograms into internal/protocol.
func (m *Metrics) ProtocolHooks() protocol.Hooks {
	return protocol.Hooks{
		OnRequestComplete: func(op string, status int, dur time.Duration) {
			m.RequestDuration.WithLabelValues(op, strconv.Itoa(status)).Observe(dur.Seconds())
		},
		OnBytesTransferred: func(direction string, n int64) {
			m.BytesTotal.WithLabelValues(direction).Add(float64(n))
		},
		OnAuthFailure: func(reason string) {
			m.AuthFailures.WithLabelValues(reason).Inc()
		},
		OnChecksumMismatch: func() {
			m.ChecksumMismatch.Inc()
		},
	}
}

// StartCollector periodically refreshes disk, gc_queue, and pgxpool gauges.
func (m *Metrics) StartCollector(ctx context.Context, blobs blob.Store, meta metadata.Store, pool *pgxpool.Pool, interval time.Duration) func() {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	cCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})

	collect := func() {
		if stats, err := blobs.DiskUsage(cCtx); err == nil {
			m.DiskFreeBytes.Set(float64(stats.FreeBytes))
			m.TmpBytes.Set(float64(stats.TmpBytes))
		}
		if depth, age, err := meta.CountGCQueue(cCtx); err == nil {
			m.GCQueueDepth.Set(float64(depth))
			m.GCOldestAge.Set(age.Seconds())
		}
		if pool != nil {
			st := pool.Stat()
			m.PGPoolAcquired.Set(float64(st.AcquiredConns()))
			m.PGPoolIdle.Set(float64(st.IdleConns()))
			m.PGPoolTotal.Set(float64(st.TotalConns()))
		}
	}

	go func() {
		defer close(done)
		collect()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-cCtx.Done():
				return
			case <-ticker.C:
				collect()
			}
		}
	}()

	return func() {
		cancel()
		<-done
	}
}
