package hostmgr

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const (
	metricsNamespace = "hive"
	metricsSubsystem = "hostmgr"
)

var (
	metricStreams = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "streams",
		Help:      "Current number of managed host streams",
	})

	metricReconnectTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "reconnect_total",
		Help:      "Total number of host stream reconnections",
	})

	metricSendErrorsTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "send_errors_total",
		Help:      "Total number of send delivery failures (SendErrorHandler invocations)",
	})

	metricSendQueueFullTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "send_queue_full_total",
		Help:      "Total number of Send calls rejected due to queue full",
	})
)

func recordStreamAdd()    { metricStreams.Inc() }
func recordStreamRemove() { metricStreams.Dec() }
func recordReconnect()    { metricReconnectTotal.Inc() }
func recordSendError()    { metricSendErrorsTotal.Inc() }
func recordQueueFull()    { metricSendQueueFullTotal.Inc() }
