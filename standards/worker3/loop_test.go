package worker3

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/logger"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest/observer"
)

func counterValue(t *testing.T, c prometheus.Counter) float64 {
	t.Helper()
	v := &dto.Metric{}
	require.NoError(t, c.Write(v))
	return v.GetCounter().GetValue()
}
func captureLogs(t *testing.T) *observer.ObservedLogs {
	t.Helper()
	lifecycleLogs.TakeAll()
	return lifecycleLogs
}

func TestProbeKindsElapsedTimeAndSampling(t *testing.T) {
	logs := captureLogs(t)
	cases := []struct {
		kind  string
		phase phase
		label core.Activity
	}{
		{"init", initializing, core.Activity{}}, {"begin_destroy", halting, core.Activity{}}, {"bypass_wait", bypassWait, core.Activity{}}, {"destroy", destroying, core.Activity{}},
		{"tick", running, core.Activity{}}, {"task", running, core.Activity{}}, {"maintenance", running, core.Activity{}},
		{"rpc", running, core.Activity{Kind: core.ActivityRPC, Name: "/service/Read"}}, {"cast", running, core.Activity{Kind: core.ActivityCast, Name: "/service/Cast"}},
		{"stream", running, core.Activity{Kind: core.ActivityStream, Name: "connect"}}, {"stream", running, core.Activity{Kind: core.ActivityStream, Name: "handle", Arg: 17}},
		{"stream", running, core.Activity{Kind: core.ActivityStream, Name: "disconnect"}}, {"refresh", running, core.Activity{Kind: core.ActivityRefresh}},
	}
	for i, tc := range cases {
		t.Run(fmt.Sprintf("%s_%d", tc.kind, i), func(t *testing.T) {
			base := time.Now()
			m := &Manager{config: Config{HashMax: 1, StuckThreshold: 100 * time.Millisecond}, metrics: registerMetrics(prometheus.NewRegistry())}
			w := newWorker(m, key(tc.kind), 0)
			w.state = tc.phase
			w.kind = tc.kind
			mo := &fakeMO{key: w.key}
			mo.activity.Store(&tc.label)
			w.mo = mo
			if tc.label.Kind != core.ActivityNone {
				w.kind = "task"
				if tc.kind == "refresh" {
					w.kind = "maintenance"
				}
			}
			// 观察比事件时刻晚 50ms；不能从过早的分片时刻起算。
			m.clock = func() time.Time {
				if w.mu.TryLock() {
					w.mu.Unlock()
					t.Error("observation clock outside mailbox lock")
				}
				return base.Add(50 * time.Millisecond)
			}
			w.mu.Lock()
			w.startLocked(stealable, w.kind)
			w.mu.Unlock()
			_, yes := w.probe(base)
			require.False(t, yes)
			_, yes = w.probe(base.Add(time.Millisecond))
			require.False(t, yes)
			_, yes = w.probe(base.Add(100 * time.Millisecond))
			require.False(t, yes)
			d, yes := w.probe(base.Add(150 * time.Millisecond))
			require.True(t, yes)
			require.True(t, d.first)
			fields := d.resolved().fields()
			require.Equal(t, tc.kind, fields[1].String)
			require.Equal(t, tc.label.Name, fields[2].String)
			require.EqualValues(t, tc.label.Arg, fields[3].Integer)
			logger.Warn("classification", fields...)
			_, yes = w.probe(base.Add(200 * time.Millisecond))
			require.False(t, yes)
			d, yes = w.probe(base.Add(time.Second))
			require.True(t, yes)
			require.False(t, d.first)
			w.mu.Lock()
			w.startLocked(stealable, "task")
			w.mu.Unlock()
			_, yes = w.probe(base.Add(time.Second))
			require.False(t, yes)
			for _, exec := range []execution{idle, stolen} {
				w.exec = exec
				_, yes = w.probe(base.Add(2 * time.Second))
				require.False(t, yes)
			}
		})
	}
	require.Len(t, logs.FilterMessage("classification").All(), len(cases))
}
func TestProbeCountsOnceAndDoesNotKill(t *testing.T) {
	clock := newClock()
	g := newGate(t)
	f := &fakeMO{key: key("stuck")}
	m := newManager(core.ManagedObjectFactoryFunc(func(core.ObjectKey) core.ManagedObjectI { return f }), clock.now, testHooks{},
		func(c *Config) { c.HashMax, c.StuckThreshold = 1, time.Hour })
	t.Cleanup(func() { m.Stop(); m.WaitStop() })
	ready(t, m, f.key)
	require.NoError(t, m.Dispatch(f.key, func(core.WrapObject, error) { g.block() }))
	await(t, g.entered)
	before := counterValue(t, m.metrics.stuck.WithLabelValues("task"))
	m.probeShard(0, clock.now())
	clock.add(time.Hour)
	m.probeShard(0, clock.now())
	m.probeShard(0, clock.now())
	require.Equal(t, before+1, counterValue(t, m.metrics.stuck.WithLabelValues("task")))
	require.Zero(t, f.destroyCount.Load())
	require.True(t, m.Exist(f.key))
	g.open()
}
func TestEvictionBusinessAndBypassActivity(t *testing.T) {
	for _, mode := range []string{"task", "bypass", "maintenance", "tick"} {
		t.Run(mode, func(t *testing.T) {
			f := &fakeMO{key: key(mode)}
			m := managerFor(t, f, func(c *Config) { c.EvictMaxIdleTime = time.Second }, testHooks{})
			w := ready(t, m, f.key)
			base := time.Now()
			m.evictOnce(base)
			require.True(t, m.Exist(f.key))
			g := newGate(t)
			var returned <-chan struct{}
			switch mode {
			case "task":
				require.NoError(t, m.Dispatch(f.key, func(core.WrapObject, error) { g.block() }))
			case "maintenance":
				require.NoError(t, maintenance(m)(func(core.WrapObject, error) { g.block() }))
			case "tick":
				f.tickFn = func(int64, int64) { g.block() }
				m.Tick(0, 1)
			case "bypass":
				returned = async(func() { _ = m.TryExecute(f.key, func(core.WrapObject, error) { g.block() }) })
			}
			await(t, g.entered)
			m.evictOnce(base.Add(200 * time.Millisecond))
			m.evictOnce(base.Add(400 * time.Millisecond))
			g.open()
			if returned != nil {
				await(t, returned)
			} else {
				eventually(t, func() bool { return idleWorker(w) })
			}
			m.evictOnce(base.Add(1100 * time.Millisecond))
			if mode == "task" || mode == "bypass" {
				require.True(t, m.Exist(f.key))
				m.evictOnce(base.Add(2200 * time.Millisecond))
			}
			eventually(t, func() bool { return !m.Exist(f.key) })
			require.EqualValues(t, core.IdleKick, f.reason.Load())
		})
	}
}
func TestEvictionLongBypassWaitAndCandidateRecheck(t *testing.T) {
	f := &fakeMO{key: key("long_bypass")}
	m := managerFor(t, f, func(c *Config) { c.EvictMaxIdleTime = time.Second }, testHooks{})
	w := ready(t, m, f.key)
	g := newGate(t)
	done := async(func() { _ = m.TryExecute(f.key, func(core.WrapObject, error) { g.block() }) })
	await(t, g.entered)
	now := time.Now()
	m.evictOnce(now)
	m.evictOnce(now.Add(2 * time.Second))
	eventually(t, func() bool { return stateIs(w, bypassWait) })
	require.Zero(t, f.destroyCount.Load())
	g.open()
	await(t, done)
	f2 := &fakeMO{key: key("recheck")}
	selected := newGate(t)
	m2 := managerFor(t, f2, func(c *Config) { c.EvictMaxIdleTime = time.Second }, testHooks{boundary: func(name string, _ *worker) {
		if name == "evict_selected" {
			selected.block()
		}
	}})
	w2 := ready(t, m2, f2.key)
	m2.evictOnce(now)
	scan := async(func() { m2.evictOnce(now.Add(2 * time.Second)) })
	await(t, selected.entered)
	g2 := newGate(t)
	require.NoError(t, m2.Dispatch(f2.key, func(core.WrapObject, error) { g2.block() }))
	await(t, g2.entered)
	selected.open()
	await(t, scan)
	require.False(t, w2.closeSet)
	g2.open()
}
func TestEvictionOldestBatchAndMaintenanceOnly(t *testing.T) {
	m := testManager(t, core.ManagedObjectFactoryFunc(func(k core.ObjectKey) core.ManagedObjectI { return &fakeMO{key: k} }), func(c *Config) { c.EvictMaxObjects = 1; c.EvictBatch = 2 }, testHooks{})
	ws := make([]*worker, 10)
	now := time.Now()
	for i := range ws {
		ws[i] = ready(t, m, key(fmt.Sprint(i)))
		w := ws[i]
		w.mu.Lock()
		w.active.Store(false)
		w.idleSince = now.Add(time.Duration(i) * time.Second)
		w.mu.Unlock()
	}
	before := counterValue(t, m.metrics.evicted)
	m.evictOnce(now.Add(time.Minute))
	eventually(t, func() bool { return m.Count() == 8 })
	require.False(t, m.Exist(ws[0].key))
	require.False(t, m.Exist(ws[1].key))
	require.Equal(t, before+2, counterValue(t, m.metrics.evicted))
	// idle 的 maintenance 队列不阻止淘汰；队列仍会在 sealing 排空。
	w := newWorker(&Manager{config: Config{QueueSize: 1}}, key("maintenance_only"), 0)
	w.state, w.exec = running, idle
	w.active.Store(false)
	require.NoError(t, w.enqueue(noop, false, false))
	_, ok := w.evictionCandidate(now)
	require.True(t, ok)
	require.True(t, w.evict())
	require.Equal(t, core.IdleKick, w.reason)
}
func TestContinuousSlowTicksAlternateQueue(t *testing.T) {
	f := &fakeMO{key: key("tick_fair")}
	m := managerFor(t, f, nil, testHooks{})
	ready(t, m, f.key)
	var mu sync.Mutex
	var order []string
	first := newGate(t)
	var ticks atomic.Int64
	f.tickFn = func(int64, int64) {
		mu.Lock()
		order = append(order, "tick")
		mu.Unlock()
		if ticks.Add(1) == 1 {
			first.block()
		}
		m.Tick(0, ticks.Load()+1)
	}
	m.Tick(0, 1)
	await(t, first.entered)
	l := newLedger()
	for _, tag := range []string{"business", "maintenance", "business"} {
		id, record := l.task()
		task := func(o core.WrapObject, e error) { record(o, e); mu.Lock(); order = append(order, tag); mu.Unlock() }
		var err error
		if tag == "maintenance" {
			err = maintenance(m)(task)
		} else {
			err = m.Dispatch(f.key, task)
		}
		l.decide(id, err)
		require.NoError(t, err)
	}
	first.open()
	l.audit(t)
	m.Kick([]string{f.key.WorkerKey()}, core.Requested)
	eventually(t, func() bool { return !m.Exist(f.key) })
	mu.Lock()
	defer mu.Unlock()
	require.GreaterOrEqual(t, len(order), 6)
	require.Equal(t, []string{"tick", "business", "tick", "maintenance", "tick", "business"}, order[:6])
}
func TestSelfReplenishingMaintenanceStopsAtSeal(t *testing.T) {
	f := &fakeMO{key: key("replenish")}
	m := managerFor(t, f, nil, testHooks{})
	ready(t, m, f.key)
	d := maintenance(m)
	var total atomic.Int64
	var task core.Task
	task = func(core.WrapObject, error) { total.Add(1); _ = d(task) }
	require.NoError(t, d(task))
	l := newLedger()
	for range 20 {
		id, task := l.task()
		l.decide(id, m.Dispatch(f.key, task))
	}
	l.audit(t)
	m.Kick([]string{f.key.WorkerKey()}, core.Requested)
	eventually(t, func() bool { return !m.Exist(f.key) })
	require.Positive(t, total.Load())
}
func TestManagerSerialEventSources(t *testing.T) {
	// 使用真正的事件处理循环，手动 channel 代替定时器；不启动第二个 manager。
	c := buildConfig([]func(*Config){func(c *Config) { c.HashMax, c.StuckThreshold = 1, time.Hour }})
	factory := core.ManagedObjectFactoryFunc(func(k core.ObjectKey) core.ManagedObjectI { return &fakeMO{key: k} })
	events := make(chan string, 20)
	m := &Manager{factory: factory, config: c, metrics: initMetrics(), clock: time.Now, destroySem: make(chan struct{}, 64), inbox: make(chan managerEvent, 16), done: make(chan struct{}), allDone: make(chan struct{})}
	// 复用一个空管理器的表，但先结束它自己的事件循环。
	empty := managerFor(t, &fakeMO{}, nil, testHooks{})
	empty.Stop()
	m.workers = empty.workers
	m.failures.clock, m.failures.window, m.failures.gauge = time.Now, time.Minute, m.metrics.failures
	m.hooks.managerEvent = func(name string) { events <- name }
	tick, probe := make(chan int, 1), make(chan int, 1)
	evict, sweep := make(chan time.Time, 1), make(chan time.Time, 1)
	go m.events(tick, probe, evict, sweep)
	t.Cleanup(func() { m.Stop(); m.WaitStop() })
	ready(t, m, key("events"))
	g := newGate(t)
	migration := async(func() { m.CheckAndKickObjects(func(core.ObjectKey) bool { g.block(); return true }) })
	await(t, g.entered)
	tick <- 0
	probe <- 0
	require.Empty(t, events)
	g.open()
	await(t, migration)
	require.Equal(t, "migrate", <-events)
	got := map[string]bool{<-events: true, <-events: true}
	require.True(t, got["tick"])
	require.True(t, got["probe"])
	evict <- time.Now()
	require.Equal(t, "evict", <-events)
	sweep <- time.Now()
	require.Equal(t, "sweep", <-events)
	m.Stop()
	require.Equal(t, "stop", <-events)
	m.WaitStop()
}
func TestAutomaticTickProbeAndEvictTimers(t *testing.T) {
	for _, mode := range []string{"tick", "probe", "evict"} {
		t.Run(mode, func(t *testing.T) {
			observed := make(chan struct{})
			var once sync.Once
			f := &fakeMO{key: key(mode)}
			m := managerFor(t, f, func(c *Config) {
				switch mode {
				case "tick":
					c.TickDuration = 50 * time.Millisecond
				case "probe":
					c.StuckThreshold = 50 * time.Millisecond
				case "evict":
					c.EvictDuration = 50 * time.Millisecond
					c.EvictMaxIdleTime = 50 * time.Millisecond
				}
			}, testHooks{managerEvent: func(name string) {
				if name == mode {
					once.Do(func() { close(observed) })
				}
			}})
			ready(t, m, f.key)
			await(t, observed)
		})
	}
}
