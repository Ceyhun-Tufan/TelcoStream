package telemetry

import (
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	// Gateway metrics
	HTTPRequestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "telcostream_http_requests_total",
		Help: "Total number of HTTP requests handled by the Ingestion Gateway.",
	}, []string{"method", "path", "status"})

	HTTPRequestDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "telcostream_http_request_duration_seconds",
		Help:    "HTTP request latency distribution in seconds.",
		Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0},
	}, []string{"path"})

	RateLimitRejectedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "telcostream_rate_limit_rejected_total",
		Help: "Total number of requests rejected with HTTP 429 by the distributed rate limiter.",
	})

	// Quota Engine metrics
	CDRProcessedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "telcostream_cdr_processed_total",
		Help: "Total number of CDR messages processed by the Quota Engine.",
	}, []string{"status"})

	QuotaAlertsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "telcostream_quota_alerts_total",
		Help: "Total number of quota alerts emitted to Kafka.",
	}, []string{"alert_type"})

	WorkerQueueDepth = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "telcostream_worker_queue_depth",
		Help: "Current number of CDR jobs waiting in the worker pool buffered channel.",
	})

	DBBatchFlushDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "telcostream_db_batch_flush_duration_seconds",
		Help:    "Duration of PostgreSQL micro-batch flush operations in seconds.",
		Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5},
	})

	DBBatchSize = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "telcostream_db_batch_size",
		Help:    "Number of CDR records written per PostgreSQL micro-batch flush.",
		Buckets: []float64{1, 10, 50, 100, 250, 500, 1000},
	})
)

// Handler returns the Prometheus HTTP metrics handler for /metrics.
func Handler() http.Handler {
	return promhttp.Handler()
}

// HTTPMetricsMiddleware instruments Chi HTTP routes with request count and latency histograms.
func HTTPMetricsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)

		next.ServeHTTP(ww, r)

		routePattern := r.URL.Path
		if rctx := chi.RouteContext(r.Context()); rctx != nil {
			if pattern := rctx.RoutePattern(); pattern != "" {
				routePattern = pattern
			}
		}

		status := ww.Status()
		if status == 0 {
			status = http.StatusOK
		}

		HTTPRequestsTotal.WithLabelValues(r.Method, routePattern, strconv.Itoa(status)).Inc()
		HTTPRequestDuration.WithLabelValues(routePattern).Observe(time.Since(start).Seconds())
	})
}
