package naming

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// 指标命名与 hive 其他模块保持一致：namespace 统一为 hive，subsystem 为模块名。
const (
	metricsNamespace   = "hive"
	discoverySubsystem = "naming_discovery"
	registrySubsystem  = "naming_registry"
)

// ============================================================================
// Discovery Metrics (Prometheus)
// ============================================================================

// DiscoveryStopReason 停止原因
type DiscoveryStopReason string

const (
	DiscoveryStopReasonContextCancelled DiscoveryStopReason = "context_cancelled"
	DiscoveryStopReasonMaxRetries       DiscoveryStopReason = "max_retries_exceeded"
)

var (
	discoveryWatchTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: metricsNamespace,
			Subsystem: discoverySubsystem,
			Name:      "watch_total",
			Help:      "Total number of watch operations started",
		},
		[]string{"prefix"},
	)

	discoveryWatchStoppedTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: metricsNamespace,
			Subsystem: discoverySubsystem,
			Name:      "watch_stopped_total",
			Help:      "Total number of watch operations stopped",
		},
		[]string{"prefix", "reason"},
	)

	discoveryWatchRetryTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: metricsNamespace,
			Subsystem: discoverySubsystem,
			Name:      "watch_retry_total",
			Help:      "Total number of watch retry attempts",
		},
		[]string{"prefix"},
	)

	discoveryEntriesUpdatedTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: metricsNamespace,
			Subsystem: discoverySubsystem,
			Name:      "entries_updated_total",
			Help:      "Total number of entries updated",
		},
		[]string{"prefix", "type"},
	)

	discoveryActiveWatches = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: metricsNamespace,
			Subsystem: discoverySubsystem,
			Name:      "active_watches",
			Help:      "Number of currently active watch operations",
		},
	)
)

// ============================================================================
// Registry Metrics (Prometheus)
// ============================================================================

// RegistryStopReason 停止原因
type RegistryStopReason string

const (
	RegistryStopReasonContextCancelled RegistryStopReason = "context_cancelled" // 包含主动 Stop() 和用户 ctx 取消
	RegistryStopReasonMaxRetries       RegistryStopReason = "max_retries_exceeded"
	RegistryStopReasonEtcdError        RegistryStopReason = "etcd_error"
)

var (
	registryRegisterTotal = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: metricsNamespace,
			Subsystem: registrySubsystem,
			Name:      "register_total",
			Help:      "Total number of register operations started",
		},
	)

	registryRegisterStoppedTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: metricsNamespace,
			Subsystem: registrySubsystem,
			Name:      "register_stopped_total",
			Help:      "Total number of register operations stopped",
		},
		[]string{"reason"},
	)

	registryRegisterRetryTotal = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: metricsNamespace,
			Subsystem: registrySubsystem,
			Name:      "register_retry_total",
			Help:      "Total number of register retry attempts",
		},
	)

	registryActiveRegistrations = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: metricsNamespace,
			Subsystem: registrySubsystem,
			Name:      "active_registrations",
			Help:      "Number of currently active registrations",
		},
	)
)
