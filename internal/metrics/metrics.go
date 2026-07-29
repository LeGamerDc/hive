// Package metrics provides Prometheus metrics for the Hive framework.
// These are core system metrics used by dispatcher and ObjectManager.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const (
	namespace = "hive"
)

// Occupy result labels
const (
	ResultSuccess        = "success"
	ResultErrorRetry     = "error_retry"
	ResultErrorWrongNode = "error_wrong_node"
	ResultErrorWrongFlag = "error_wrong_flag"
	ResultErrorInitFail  = "error_init_fail"
)

// Stream type labels
const (
	StreamTypeObject = "object"
	StreamTypeHost   = "host"
)

var (
	// ObjectOccupyTotal counts Occupy operations
	ObjectOccupyTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "object_occupy_total",
			Help:      "Total number of Occupy operations",
		},
		[]string{"ns", "result"},
	)

	// ObjectOccupyDuration measures Occupy operation duration
	ObjectOccupyDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "object_occupy_duration_seconds",
			Help:      "Duration of Occupy operations in seconds",
			Buckets:   prometheus.DefBuckets,
		},
		[]string{"ns"},
	)

	// ObjectDestroyDuration measures Destroy operation duration
	ObjectDestroyDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "object_destroy_duration_seconds",
			Help:      "Duration of Destroy operations in seconds",
			Buckets:   prometheus.DefBuckets,
		},
		[]string{"ns"},
	)

	// ObjectRefreshErrorsTotal counts Refresh errors
	ObjectRefreshErrorsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "object_refresh_errors_total",
			Help:      "Total number of Refresh errors",
		},
		[]string{"ns"},
	)

	// ObjectDestroyErrorsTotal counts Destroy errors
	ObjectDestroyErrorsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "object_destroy_errors_total",
			Help:      "Total number of Destroy errors",
		},
		[]string{"ns"},
	)

	// ObjectHaltingTimeoutTotal counts BeginDestroy timeout events
	ObjectHaltingTimeoutTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "object_halting_timeout_total",
			Help:      "Total number of BeginDestroy timeout events",
		},
		[]string{"ns"},
	)

	// StreamConnections tracks current stream connections
	StreamConnections = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "stream_connections",
			Help:      "Current number of stream connections",
		},
		[]string{"type"},
	)
)

// RecordOccupy records an Occupy operation result and duration
func RecordOccupy(ns, result string, durationSeconds float64) {
	ObjectOccupyTotal.WithLabelValues(ns, result).Inc()
	ObjectOccupyDuration.WithLabelValues(ns).Observe(durationSeconds)
}

// RecordOccupyError records an Occupy error (without duration)
func RecordOccupyError(ns, result string) {
	ObjectOccupyTotal.WithLabelValues(ns, result).Inc()
}

// RecordDestroy records a Destroy operation duration
func RecordDestroy(ns string, durationSeconds float64) {
	ObjectDestroyDuration.WithLabelValues(ns).Observe(durationSeconds)
}

// RecordRefreshError records a Refresh error
func RecordRefreshError(ns string) {
	ObjectRefreshErrorsTotal.WithLabelValues(ns).Inc()
}

// RecordDestroyError records a Destroy error
func RecordDestroyError(ns string) {
	ObjectDestroyErrorsTotal.WithLabelValues(ns).Inc()
}

// RecordHaltingTimeout records a BeginDestroy timeout event
func RecordHaltingTimeout(ns string) {
	ObjectHaltingTimeoutTotal.WithLabelValues(ns).Inc()
}

// StreamConnectionInc increments stream connection count
func StreamConnectionInc(streamType string) {
	StreamConnections.WithLabelValues(streamType).Inc()
}

// StreamConnectionDec decrements stream connection count
func StreamConnectionDec(streamType string) {
	StreamConnections.WithLabelValues(streamType).Dec()
}
