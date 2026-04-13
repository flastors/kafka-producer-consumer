package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// Producer metrics
	ProducerMessagesTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "producer_messages_total",
			Help: "Total messages produced",
		},
		[]string{"send_type"}, // sync, async, batch
	)

	ProducerErrorsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "producer_errors_total",
			Help: "Total producer errors",
		},
		[]string{"error_type"},
	)

	ProducerRetryTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "producer_retry_total",
			Help: "Total producer retries",
		},
		[]string{"send_type"},
	)

	ProducerLatencyMs = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "producer_latency_ms",
			Help:    "Producer message latency in ms",
			Buckets: []float64{1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000},
		},
		[]string{"send_type"}, // sync, async, batch
	)

	ProducerBatchSize = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "producer_batch_size",
			Help:    "Producer batch sizes",
			Buckets: []float64{1, 10, 50, 100, 500, 1000, 5000, 10000},
		},
	)

	// Consumer metrics
	ConsumerMessagesTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "consumer_messages_total",
			Help: "Total messages consumed",
		},
		[]string{"status"},
	)

	ConsumerErrorsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "consumer_errors_total",
			Help: "Total consumer errors",
		},
		[]string{"error_type"},
	)

	ConsumerLagBytes = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "consumer_lag_bytes",
			Help: "Consumer lag in bytes",
		},
	)

	ConsumerBatchSize = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "consumer_batch_size",
			Help:    "Consumer batch sizes",
			Buckets: []float64{1, 10, 50, 100, 500, 1000, 5000},
		},
	)

	// ClickHouse metrics
	ClickHouseInsertTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "clickhouse_insert_total",
			Help: "Total ClickHouse inserts",
		},
		[]string{"table", "status"},
	)

	ClickHouseInsertDurationMs = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "clickhouse_insert_duration_ms",
			Help:    "ClickHouse insert duration in ms",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"table"},
	)

	// DLQ metrics
	DLQMessagesTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "dlq_messages_total",
			Help: "Total DLQ messages",
		},
		[]string{"reason"},
	)
)
