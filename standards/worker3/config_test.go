package worker3

import (
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/legamerdc/hive/core"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func TestConfigDefaults(t *testing.T) {
	require.Panics(t, func() { New(nil) })
	c := buildConfig(nil)
	want := Defaults()
	want.StopStallTimeout = want.BeginDestroyTimeout + 10*time.Second // 唯一的派生值
	require.Equal(t, want, c)
	require.Equal(t, 1024, c.QueueSize)
	require.Equal(t, 377, c.HashMax)
	require.Equal(t, 64, c.DestroyConcurrency)
	require.Equal(t, 64, c.EvictBatch)
	require.Equal(t, 3*time.Second, c.BeginDestroyTimeout)
	require.Equal(t, 30*time.Second, c.StuckThreshold)
	require.Equal(t, time.Minute, c.InitFailureWindow)
	require.Zero(t, c.TickDuration)
	require.Zero(t, c.EvictDuration)
	require.Nil(t, c.InitBackoff)
}
func TestConfigOverrides(t *testing.T) {
	// 依次应用，nil 跳过，后者覆盖前者；未写的字段保持默认值。
	c := buildConfig([]func(*Config){
		func(c *Config) { c.QueueSize, c.BeginDestroyTimeout = 8, time.Second },
		nil,
		func(c *Config) { c.QueueSize = 16 },
	})
	require.Equal(t, 16, c.QueueSize)
	require.Equal(t, 377, c.HashMax)
	require.Equal(t, 11*time.Second, c.StopStallTimeout) // 跟随覆盖后的 BeginDestroyTimeout
	// 过小的正周期按分片数取下限；显式的 StopStallTimeout 保留。
	c = buildConfig([]func(*Config){func(c *Config) { c.TickDuration, c.StuckThreshold, c.StopStallTimeout = 1, 1, time.Second }})
	require.Equal(t, time.Duration(c.HashMax), c.TickDuration)
	require.Equal(t, time.Duration(c.HashMax), c.StuckThreshold)
	require.Equal(t, time.Second, c.StopStallTimeout)
	// <= 0 表示关闭的字段原样保留。
	c = buildConfig([]func(*Config){func(c *Config) { c.StuckThreshold, c.TickDuration = 0, -1 }})
	require.Zero(t, c.StuckThreshold)
	require.Equal(t, time.Duration(-1), c.TickDuration)
}
func TestConfigInvalidPanics(t *testing.T) {
	factory := core.ManagedObjectFactoryFunc(func(k core.ObjectKey) core.ManagedObjectI { return &fakeMO{key: k} })
	for name, override := range map[string]func(*Config){
		"QueueSize":           func(c *Config) { c.QueueSize = 0 },
		"QueueSize overflow":  func(c *Config) { c.QueueSize = math.MaxInt32 + 1 },
		"HashMax":             func(c *Config) { c.HashMax = -1 },
		"BeginDestroyTimeout": func(c *Config) { c.BeginDestroyTimeout = 0 },
		"DestroyConcurrency":  func(c *Config) { c.DestroyConcurrency = 0 },
		"EvictBatch":          func(c *Config) { c.EvictBatch = 0 },
		"InitFailureWindow":   func(c *Config) { c.InitFailureWindow = -time.Second },
	} {
		require.Panics(t, func() { New(factory, override) }, name)
	}
}
func TestConfigOverrideAppliesToPrivateCopy(t *testing.T) {
	factory := core.ManagedObjectFactoryFunc(func(k core.ObjectKey) core.ManagedObjectI { return &fakeMO{key: k} })
	var leaked *Config
	m := New(factory, func(c *Config) { c.QueueSize = 8; leaked = c })
	leaked.QueueSize = 1
	require.Equal(t, 8, m.config.QueueSize)
	m.Stop()
	m.WaitStop()
}
func TestMetricsAlreadyRegisteredAndConflict(t *testing.T) {
	registry := prometheus.NewRegistry()
	a, b := registerMetrics(registry), registerMetrics(registry)
	require.Same(t, a.objects, b.objects)
	require.Same(t, a.waiting, b.waiting)
	require.Same(t, a.failures, b.failures)
	conflict := prometheus.NewRegistry()
	require.NoError(t, conflict.Register(prometheus.NewGauge(prometheus.GaugeOpts{Name: "hive_worker_objects", Help: "incompatible description"})))
	require.Panics(t, func() { registerMetrics(conflict) })
}
func TestHotAdmissionDoesNotReadClock(t *testing.T) {
	var cold atomic.Bool
	factory := core.ManagedObjectFactoryFunc(func(k core.ObjectKey) core.ManagedObjectI { return &fakeMO{key: k} })
	m := newManager(factory, func() time.Time {
		if !cold.Load() {
			panic("clock on hot path")
		}
		return time.Now()
	}, testHooks{}, func(c *Config) { c.HashMax, c.StuckThreshold = 1, 0 })
	t.Cleanup(func() { cold.Store(true); m.Stop(); m.WaitStop() })
	k := key("clock_free")
	ready(t, m, k)
	for range 100 {
		require.NoError(t, m.Dispatch(k, noop))
		require.NoError(t, m.TryDispatch(k, noop))
		require.NoError(t, m.TryExecute(k, noop))
		require.NoError(t, maintenance(m)(noop))
	}
	ready(t, m, k)
}
