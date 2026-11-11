package worker3

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/legamerdc/hive/algo/container/concurrenthashmap"
	"github.com/legamerdc/hive/core"
	"github.com/stretchr/testify/require"
)

func TestDestroyConcurrencyAndLongTail(t *testing.T) {
	started := make(chan string, 20)
	releases := make(chan struct{}, 20)
	long := newGate(t)
	var active, peak atomic.Int64
	m := testManager(t, core.ManagedObjectFactoryFunc(func(k core.ObjectKey) core.ManagedObjectI {
		return &fakeMO{key: k, destroyFn: func(core.CloseReason) error {
			n := active.Add(1)
			for old := peak.Load(); n > old; old = peak.Load() {
				if peak.CompareAndSwap(old, n) {
					break
				}
			}
			started <- k.ObjectKey
			if k.ObjectKey == "long" {
				long.block()
			} else {
				<-releases
			}
			active.Add(-1)
			return nil
		}}
	}), func(c *Config) { c.DestroyConcurrency = 2 }, testHooks{})
	ready(t, m, key("long"))
	for i := range 19 {
		ready(t, m, key(fmt.Sprint(i)))
	}
	baseWaiting := gaugeValue(t, m.metrics.waiting)
	baseDestroying := gaugeValue(t, m.metrics.destroying)
	m.Kick([]string{key("long").WorkerKey()}, core.Requested)
	require.Equal(t, "long", <-started)
	await(t, long.entered)
	m.Stop()
	await(t, m.done)
	<-started
	eventually(t, func() bool { return gaugeValue(t, m.metrics.waiting) == baseWaiting+18 })
	require.Equal(t, baseDestroying+2, gaugeValue(t, m.metrics.destroying))
	require.EqualValues(t, 2, peak.Load())
	for range 19 {
		releases <- struct{}{}
	}
	eventually(t, func() bool { return m.Count() == 1 })
	require.EqualValues(t, 2, peak.Load())
	require.EqualValues(t, 1, active.Load())
	require.Empty(t, m.inbox)
	long.open()
	m.WaitStop()
	require.Zero(t, m.Count())
	require.Empty(t, m.destroySem)
	require.Equal(t, baseWaiting, gaugeValue(t, m.metrics.waiting))
	require.Equal(t, baseDestroying, gaugeValue(t, m.metrics.destroying))
}
func TestKillAwaitPermitAndRecheckAfterToken(t *testing.T) {
	for _, afterToken := range []bool{false, true} {
		t.Run(fmt.Sprint(afterToken), func(t *testing.T) {
			received := newGate(t)
			f := &fakeMO{key: key("permit")}
			hooks := testHooks{}
			if afterToken {
				hooks.boundary = func(name string, _ *worker) {
					if name == "permit_received" {
						received.block()
					}
				}
			}
			m := managerFor(t, f, func(c *Config) { c.DestroyConcurrency = 1 }, hooks)
			w := ready(t, m, f.key)
			if !afterToken {
				m.destroySem <- struct{}{}
			}
			m.Kick([]string{f.key.WorkerKey()}, core.Requested)
			if afterToken {
				await(t, received.entered)
			} else {
				eventually(t, func() bool { return stateIs(w, awaitPermit) })
			}
			m.Kill(f.key)
			received.open()
			eventually(t, func() bool { return !m.Exist(f.key) })
			require.EqualValues(t, core.ForceKill, f.reason.Load())
			if afterToken {
				require.Empty(t, m.destroySem)
			} else {
				require.Len(t, m.destroySem, 1)
				<-m.destroySem
			}
		})
	}
}
func TestStaleNotifyDoesNotBecomeKill(t *testing.T) {
	var armed atomic.Bool
	notify := newGate(t)
	done := make(chan struct{})
	begin := make(chan struct{})
	f := &fakeMO{key: key("stale"), beginFn: func(context.Context) <-chan struct{} { close(begin); return done }}
	m := managerFor(t, f, func(c *Config) { c.DestroyConcurrency = 1 }, testHooks{beforeNotify: func() {
		if armed.CompareAndSwap(true, false) {
			notify.block()
		}
	}})
	w := ready(t, m, f.key)
	m.destroySem <- struct{}{}
	m.Kick([]string{f.key.WorkerKey()}, core.Requested)
	await(t, begin)
	eventually(t, func() bool { w.mu.Lock(); defer w.mu.Unlock(); return w.state == halting && w.parked })
	armed.Store(true)
	r := make(chan error, 1)
	go func() { r <- m.TryDispatch(f.key, noop) }()
	await(t, notify.entered)
	close(done)
	eventually(t, func() bool { return stateIs(w, awaitPermit) })
	notify.open()
	require.NoError(t, <-r)
	eventually(t, func() bool { return len(w.notify) == 0 })
	require.Zero(t, f.destroyCount.Load())
	require.Len(t, m.destroySem, 1)
	m.Kick([]string{f.key.WorkerKey()}, core.Shutdown)
	m.Tick(0, 100)
	m.evictOnce(time.Now())
	require.Empty(t, w.notify)
	<-m.destroySem
	eventually(t, func() bool { return !m.Exist(f.key) })
	require.EqualValues(t, core.Requested, f.reason.Load())
}
func TestStopBeforeCreateBarrier(t *testing.T) {
	g := newGate(t)
	var factories atomic.Int64
	m := testManager(t, core.ManagedObjectFactoryFunc(func(k core.ObjectKey) core.ManagedObjectI { factories.Add(1); return &fakeMO{key: k} }), nil, testHooks{beforeCreate: g.block})
	r := make(chan error, 1)
	go func() { r <- m.Dispatch(key("late"), noop) }()
	await(t, g.entered)
	m.Stop()
	m.WaitStop()
	g.open()
	require.ErrorIs(t, <-r, core.ErrClosing)
	require.Zero(t, factories.Load())
	m.Stop()
	m.CheckAndKickObjects(func(core.ObjectKey) bool { return false })
}
func TestAllDoneWaitsForScanAndAdmitPublication(t *testing.T) {
	var armed atomic.Bool
	admitGate := newGate(t)
	destroyGate := newGate(t)
	m := testManager(t, core.ManagedObjectFactoryFunc(func(k core.ObjectKey) core.ManagedObjectI {
		f := &fakeMO{key: k}
		if k.ObjectKey == "new" {
			f.destroyFn = func(core.CloseReason) error { destroyGate.block(); return nil }
		}
		return f
	}), func(c *Config) { c.HashMax = 2 }, testHooks{inAdmit: func() {
		if armed.CompareAndSwap(true, false) {
			admitGate.block()
		}
	}})
	old := key("old")
	for keyOf(old).Hash()%2 == keyOf(key("new")).Hash()%2 {
		old.ObjectKey += "x"
	}
	ready(t, m, old)
	armed.Store(true)
	r := make(chan error, 1)
	go func() { r <- m.Dispatch(key("new"), noop) }()
	await(t, admitGate.entered)
	stopReturned := async(m.Stop)
	eventually(t, m.closed.Load)
	m.Kill(old)
	eventually(t, func() bool { return m.Count() == 0 })
	require.False(t, channelDone(m.allDone))
	require.False(t, channelDone(m.done))
	admitGate.open()
	// 放行后，停机扫描可能先于这次入队把新 worker 带进 halting：两种结果都合法。
	if err := <-r; err != nil {
		require.ErrorIs(t, err, core.ErrHalting)
	}
	await(t, stopReturned)
	await(t, destroyGate.entered)
	require.False(t, channelDone(m.allDone))
	waitReturned := async(m.WaitStop)
	require.False(t, channelDone(waitReturned))
	destroyGate.open()
	await(t, waitReturned)
	require.True(t, channelDone(m.allDone))
}
func TestWaitStopStallHardLimitAndPermitSurvives(t *testing.T) {
	for _, hard := range []bool{false, true} {
		t.Run(fmt.Sprint(hard), func(t *testing.T) {
			first := newGate(t)
			lastDone := make(chan struct{})
			lastBegin := make(chan struct{})
			m := testManager(t, core.ManagedObjectFactoryFunc(func(k core.ObjectKey) core.ManagedObjectI {
				f := &fakeMO{key: k}
				if k.ObjectKey == "first" {
					f.destroyFn = func(core.CloseReason) error { first.block(); return nil }
				} else {
					f.beginFn = func(context.Context) <-chan struct{} { close(lastBegin); return lastDone }
				}
				return f
			}), func(c *Config) {
				c.DestroyConcurrency = 1
				c.StopStallTimeout = 50 * time.Millisecond
				if hard {
					c.StopStallTimeout = time.Hour
					c.StopWaitMax = 50 * time.Millisecond
				}
			}, testHooks{})
			ready(t, m, key("first"))
			last := ready(t, m, key("last"))
			m.Kick([]string{key("first").WorkerKey()}, core.Requested)
			await(t, first.entered)
			m.Stop()
			await(t, lastBegin)
			start := time.Now()
			m.WaitStop()
			require.GreaterOrEqual(t, time.Since(start), 50*time.Millisecond)
			require.EqualValues(t, 2, m.Count())
			require.False(t, channelDone(m.allDone))
			close(lastDone)
			eventually(t, func() bool { return stateIs(last, awaitPermit) })
			require.Len(t, m.destroySem, 1)
			first.open()
			eventually(t, func() bool { return m.Count() == 0 })
			m.WaitStop()
		})
	}
}
func TestConcurrentStopWaitAndEmpty(t *testing.T) {
	f := &fakeMO{key: key("concurrent_stop")}
	m := managerFor(t, f, nil, testHooks{})
	ready(t, m, f.key)
	wait := async(m.WaitStop)
	require.False(t, channelDone(wait))
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(m.Stop)
		wg.Go(m.WaitStop)
	}
	wg.Wait()
	await(t, wait)
	require.EqualValues(t, 1, f.destroyCount.Load())
	require.True(t, channelDone(m.done))
	empty := managerFor(t, &fakeMO{}, nil, testHooks{})
	empty.Stop()
	empty.WaitStop()
}
func TestMigrationScanOutsideLocksAndStopQueued(t *testing.T) {
	m := testManager(t, core.ManagedObjectFactoryFunc(func(k core.ObjectKey) core.ManagedObjectI { return &fakeMO{key: k} }), nil, testHooks{})
	ready(t, m, key("a"))
	ready(t, m, key("b"))
	g := newGate(t)
	migration := async(func() { m.CheckAndKickObjects(func(core.ObjectKey) bool { g.block(); return false }) })
	await(t, g.entered)
	// manager 被用户 predicate 挡住，Kick 和 map 操作仍能推进。
	m.Kick([]string{key("a").WorkerKey()}, core.Requested)
	eventually(t, func() bool { return !m.Exist(key("a")) })
	stop := async(m.Stop)
	eventually(t, m.closed.Load)
	require.False(t, channelDone(stop))
	g.open()
	await(t, migration)
	await(t, stop)
	m.WaitStop()
}

func TestWaitStopProgressResetsStallDeadline(t *testing.T) {
	times := make(chan time.Time)
	checks := make(chan time.Time)
	m := &Manager{config: Config{StopStallTimeout: time.Second}, allDone: make(chan struct{}), clock: func() time.Time { return <-times }}
	m.live.Store(3)
	returned := async(func() { m.waitForObjects(checks) })
	base := time.Now()
	times <- base
	// 下一次检查源被接收，证明上一次检查已经处理到底；无需睡眠推测调度。
	tick := func(now time.Time) {
		t.Helper()
		select {
		case checks <- now:
		case <-returned:
			t.Fatal("WaitStop abandoned despite progress")
		case <-time.After(5 * time.Second):
			t.Fatal("check not consumed")
		}
		m.live.Store(2)
		times <- now
	}
	tick(base.Add(900 * time.Millisecond))
	tick(base.Add(1800 * time.Millisecond))
	tick(base.Add(1850 * time.Millisecond))
	close(m.allDone)
	await(t, returned)
}
func TestRemainingDiagnosticsAreBounded(t *testing.T) {
	logs := captureLogs(t)
	m := &Manager{config: Config{HashMax: 1}, workers: concurrenthashmap.New[workerKey, *worker](1)}
	for i := range 40 {
		k := key(fmt.Sprint(i))
		m.workers.Set(keyOf(k), newWorker(m, k, 0))
	}
	m.live.Store(40)
	m.logRemaining()
	require.Len(t, logs.FilterMessage("worker still stopping").All(), 32)
	for _, entry := range logs.FilterMessage("worker still stopping").All() {
		require.Equal(t, "init", entry.ContextMap()["kind"])
		require.NotEmpty(t, entry.ContextMap()["key"])
	}
	require.EqualValues(t, 40, logs.FilterMessage("worker stop wait abandoned").All()[0].ContextMap()["remaining"])
}

func TestDoneAndNotifyReadyTogether(t *testing.T) {
	done := make(chan struct{})
	f := &fakeMO{key: key("ready_together"), beginFn: func(context.Context) <-chan struct{} { return done }}
	m := managerFor(t, f, func(c *Config) { c.DestroyConcurrency = 1 }, testHooks{})
	w := ready(t, m, f.key)
	m.destroySem <- struct{}{}
	m.Kick([]string{f.key.WorkerKey()}, core.Requested)
	eventually(t, func() bool { return stateIs(w, halting) })
	g := newGate(t)
	require.NoError(t, m.TryDispatch(f.key, func(core.WrapObject, error) { g.block() }))
	await(t, g.entered)
	// 固定两个信号在 worker 返回循环之前都已就绪，模拟 select 留下未消费的通知。
	w.notify <- struct{}{}
	close(done)
	g.open()
	eventually(t, func() bool { return stateIs(w, awaitPermit) && len(w.notify) == 0 })
	require.Zero(t, f.destroyCount.Load())
	<-m.destroySem
	eventually(t, func() bool { return !m.Exist(f.key) })
	require.EqualValues(t, core.Requested, f.reason.Load())
}
