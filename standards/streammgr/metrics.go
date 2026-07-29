package streammgr

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const (
	metricsNamespace = "hive"
	metricsSubsystem = "streammgr"
)

var (
	metricStreams = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "streams",
		Help:      "Current number of managed streams",
	}, []string{"ns"})

	metricReconnectTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "reconnect_total",
		Help:      "Total number of stream reconnections",
	}, []string{"ns"})

	metricEvictTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "evict_total",
		Help:      "Total number of streams evicted by idle timeout",
	}, []string{"ns"})

	metricSendErrorsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "send_errors_total",
		Help:      "Total number of send delivery failures (SendErrorHandler invocations)",
	}, []string{"ns"})

	metricSendQueueFullTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "send_queue_full_total",
		Help:      "Total number of Send calls rejected due to queue full",
	}, []string{"ns"})
)

func recordStreamAdd(ns string) {
	metricStreams.WithLabelValues(ns).Inc()
}

func recordStreamRemove(ns string) {
	metricStreams.WithLabelValues(ns).Dec()
}

func recordReconnect(ns string) {
	metricReconnectTotal.WithLabelValues(ns).Inc()
}

func recordEvict(ns string) {
	metricEvictTotal.WithLabelValues(ns).Inc()
}

func recordSendError(ns string) {
	metricSendErrorsTotal.WithLabelValues(ns).Inc()
}

func recordQueueFull(ns string) {
	metricSendQueueFullTotal.WithLabelValues(ns).Inc()
}
