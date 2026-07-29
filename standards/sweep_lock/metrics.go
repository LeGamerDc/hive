package sweeplock

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const (
	metricsNamespace = "hive"
	metricsSubsystem = "sweeplock"
)

// Retry outcome labels.
const (
	resultDischarged = "discharged"
	resultError      = "error"
)

var (
	metricPending = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "pending",
		Help:      "Current number of lock claims awaiting release, summed over every Lock in the process",
	})

	metricDeferredTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "release_deferred_total",
		Help:      "Total number of releases deferred after an infrastructure error",
	}, []string{"ns"})

	metricRetryTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "retry_total",
		Help:      "Total number of background release retries by outcome",
	}, []string{"ns", "result"})

	metricPendingSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "pending_seconds",
		Help:      "How long a claim stayed pending before it was discharged",
		Buckets:   prometheus.ExponentialBuckets(1, 4, 8),
	}, []string{"ns"})
)
