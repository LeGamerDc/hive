package lock

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const (
	namespace = "hive"
)

// Lock operation labels
const (
	OpAcquire   = "acquire"
	OpRelease   = "release"
	OpRefresh   = "refresh"
	OpGetHolder = "get_holder"
)

var (
	// LockDuration measures lock operation duration
	LockDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "lock_duration_seconds",
			Help:      "Duration of lock operations in seconds",
			Buckets:   prometheus.DefBuckets,
		},
		[]string{"op"},
	)
)

// RecordLockOperation records a lock operation duration
func RecordLockOperation(op string, durationSeconds float64) {
	LockDuration.WithLabelValues(op).Observe(durationSeconds)
}
