package worker

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const (
	namespace = "hive"
	subsystem = "worker"
)

// Worker creation result labels
const (
	ResultSuccess  = "success"
	ResultInitFail = "init_fail"
)

// Worker destroy reason labels
const (
	ReasonMigrating = "migrating"
	ReasonIdleKick  = "idle_kick"
	ReasonForceKill = "force_kill"
	ReasonShutdown  = "shutdown"
)

// Dispatch error reason labels
const (
	DispatchReasonBusy    = "busy"
	DispatchReasonClosing = "closing"
)

var (
	// WorkerObjects tracks current number of workers
	WorkerObjects = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: namespace,
			Subsystem: subsystem,
			Name:      "objects",
			Help:      "Current number of worker objects",
		},
		[]string{"ns"},
	)

	// WorkerObjectsTotal counts worker creation
	WorkerObjectsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: subsystem,
			Name:      "objects_total",
			Help:      "Total number of worker objects created",
		},
		[]string{"ns", "result"},
	)

	// WorkerDestroyTotal counts worker destruction
	WorkerDestroyTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: subsystem,
			Name:      "destroy_total",
			Help:      "Total number of worker objects destroyed",
		},
		[]string{"ns", "reason"},
	)

	// WorkerEvictObjectsTotal counts evicted objects
	WorkerEvictObjectsTotal = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: subsystem,
			Name:      "evict_objects_total",
			Help:      "Total number of objects evicted by LRU",
		},
	)

	// WorkerDispatchErrorsTotal counts dispatch errors
	WorkerDispatchErrorsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: subsystem,
			Name:      "dispatch_errors_total",
			Help:      "Total number of dispatch errors",
		},
		[]string{"reason"},
	)
)

// RecordWorkerCreated records a worker creation
func RecordWorkerCreated(ns string, success bool) {
	result := ResultSuccess
	if !success {
		result = ResultInitFail
	}
	WorkerObjectsTotal.WithLabelValues(ns, result).Inc()
	if success {
		WorkerObjects.WithLabelValues(ns).Inc()
	}
}

// RecordWorkerDestroyed records a worker destruction
func RecordWorkerDestroyed(ns string, reason string) {
	WorkerDestroyTotal.WithLabelValues(ns, reason).Inc()
	WorkerObjects.WithLabelValues(ns).Dec()
}

// RecordEvictedObjects records evicted objects count
func RecordEvictedObjects(count int) {
	WorkerEvictObjectsTotal.Add(float64(count))
}

// RecordDispatchError records a dispatch error
func RecordDispatchError(reason string) {
	WorkerDispatchErrorsTotal.WithLabelValues(reason).Inc()
}
