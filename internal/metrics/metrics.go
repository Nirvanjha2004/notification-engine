package metrics

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Registry holds all Prometheus metrics for the notification engine.
type Registry struct {
	reg              *prometheus.Registry
	ingestedTotal    *prometheus.CounterVec
	deliveredTotal   *prometheus.CounterVec
	retriesTotal     *prometheus.CounterVec
	deliveryDuration *prometheus.HistogramVec
}

// NewRegistry creates an isolated Prometheus registry with all engine metrics registered.
func NewRegistry() *Registry {
	reg := prometheus.NewRegistry()

	ingested := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "notifications_ingested_total",
		Help: "Total number of notifications accepted by the ingestion API.",
	}, []string{"channel", "deduplicated"})

	delivered := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "notifications_delivered_total",
		Help: "Total number of notifications reaching a terminal state (delivered or failed_dlq).",
	}, []string{"channel", "status"})

	retries := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "notification_retries_total",
		Help: "Total number of notification delivery retry attempts.",
	}, []string{"channel"})

	duration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "delivery_duration_seconds",
		Help:    "Duration of downstream provider delivery calls in seconds.",
		Buckets: prometheus.DefBuckets,
	}, []string{"channel"})

	reg.MustRegister(ingested, delivered, retries, duration)

	return &Registry{
		reg:              reg,
		ingestedTotal:    ingested,
		deliveredTotal:   delivered,
		retriesTotal:     retries,
		deliveryDuration: duration,
	}
}

// IncIngested increments notifications_ingested_total.
func (r *Registry) IncIngested(channel string, deduplicated bool) {
	if r == nil {
		return
	}
	r.ingestedTotal.WithLabelValues(channel, strconv.FormatBool(deduplicated)).Inc()
}

// IncDelivered increments notifications_delivered_total.
func (r *Registry) IncDelivered(channel, status string) {
	if r == nil {
		return
	}
	r.deliveredTotal.WithLabelValues(channel, status).Inc()
}

// IncRetry increments notification_retries_total.
func (r *Registry) IncRetry(channel string) {
	if r == nil {
		return
	}
	r.retriesTotal.WithLabelValues(channel).Inc()
}

// ObserveDeliveryDuration records a provider delivery latency sample.
func (r *Registry) ObserveDeliveryDuration(channel string, d time.Duration) {
	if r == nil {
		return
	}
	r.deliveryDuration.WithLabelValues(channel).Observe(d.Seconds())
}

// Handler returns the HTTP handler exposing /metrics in Prometheus exposition format.
func (r *Registry) Handler() http.Handler {
	return promhttp.HandlerFor(r.reg, promhttp.HandlerOpts{})
}
