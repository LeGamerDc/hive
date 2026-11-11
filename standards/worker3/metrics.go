package worker3

import (
	"errors"
	"sync"

	"github.com/legamerdc/hive/core"
	"github.com/prometheus/client_golang/prometheus"
)

type metrics struct {
	objects                                           *prometheus.GaugeVec
	objectsTotal, destroyTotal, dispatchErrors, stuck *prometheus.CounterVec
	evicted                                           prometheus.Counter
	destroying, waiting, failures                     prometheus.Gauge
}

var initMetrics = sync.OnceValue(func() *metrics { return registerMetrics(prometheus.DefaultRegisterer) })

func collector[T prometheus.Collector](r prometheus.Registerer, c T) T {
	if err := r.Register(c); err != nil {
		var registered prometheus.AlreadyRegisteredError
		if !errors.As(err, &registered) {
			panic(err)
		}
		return registered.ExistingCollector.(T) // 同名 collector 必须具有同一类型。
	}
	return c
}

func registerMetrics(r prometheus.Registerer) *metrics {
	counter := func(name, help string, labels ...string) *prometheus.CounterVec {
		return collector(r, prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "hive", Subsystem: "worker", Name: name, Help: help}, labels))
	}
	gauge := func(name, help string) prometheus.Gauge {
		return collector(r, prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "hive", Subsystem: "worker", Name: name, Help: help}))
	}
	return &metrics{
		objects:        collector(r, prometheus.NewGaugeVec(prometheus.GaugeOpts{Namespace: "hive", Subsystem: "worker", Name: "objects", Help: "Current number of worker objects"}, []string{"ns"})),
		objectsTotal:   counter("objects_total", "Total number of worker objects created", "ns", "result"),
		destroyTotal:   counter("destroy_total", "Total number of worker objects destroyed", "ns", "reason"),
		dispatchErrors: counter("dispatch_errors_total", "Total number of dispatch errors", "reason"),
		evicted:        collector(r, prometheus.NewCounter(prometheus.CounterOpts{Namespace: "hive", Subsystem: "worker", Name: "evict_objects_total", Help: "Total number of objects evicted by LRU"})),
		destroying:     gauge("destroying", "Current number of objects being destroyed"),
		waiting:        gauge("destroy_waiting", "Current number of objects waiting for destroy permits"),
		failures:       gauge("failure_records", "Current number of init failure records"),
		stuck:          counter("stuck_total", "Total number of stuck worker steps", "kind"),
	}
}

func (m *Manager) dispatchResult(err error) error {
	var label string
	switch {
	case errors.Is(err, core.ErrObjectBusy):
		label = "busy"
	case errors.Is(err, core.ErrClosing):
		label = "closing"
	case errors.Is(err, core.ErrHalting):
		label = "halting"
	case errors.Is(err, core.ErrObjectMoved):
		label = "moved"
	}
	if label != "" {
		m.metrics.dispatchErrors.WithLabelValues(label).Inc()
	}
	return err
}
