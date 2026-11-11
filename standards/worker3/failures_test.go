package worker3

import (
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/legamerdc/hive/core"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

func failureManager(t *testing.T, clock *fakeClock, init func() error, policy func(core.ObjectKey, int, error) time.Duration, hooks testHooks) *Manager {
	factory := core.ManagedObjectFactoryFunc(func(k core.ObjectKey) core.ManagedObjectI { return &fakeMO{key: k, initFn: init} })
	m := newManager(factory, clock.now, hooks, func(c *Config) {
		c.HashMax, c.StuckThreshold, c.InitBackoff, c.InitFailureWindow = 1, 0, policy, time.Second
	})
	t.Cleanup(func() { m.Stop(); eventually(t, func() bool { return m.Count() == 0 }); m.WaitStop() })
	return m
}
func failedAttempt(t *testing.T, m *Manager, k core.ObjectKey) error {
	t.Helper()
	result := make(chan error, 1)
	err := m.Dispatch(k, func(_ core.WrapObject, e error) { result <- e })
	if err != nil {
		return err
	}
	select {
	case err = <-result:
	case <-time.After(5 * time.Second):
		t.Fatal("failure task timed out")
	}
	eventually(t, func() bool { return !m.Exist(k) })
	return err
}
func TestBackoffCountsExpiryAndSuccess(t *testing.T) {
	clock := newClock()
	failure := errors.New("database")
	var good atomic.Bool
	var calls atomic.Int64
	var mu sync.Mutex
	var counts []int
	m := failureManager(t, clock, func() error {
		calls.Add(1)
		if good.Load() {
			return nil
		}
		return failure
	}, func(_ core.ObjectKey, n int, e error) time.Duration {
		mu.Lock()
		defer mu.Unlock()
		counts = append(counts, n)
		return 100 * time.Millisecond
	}, testHooks{})
	k := key("retry")
	require.ErrorIs(t, failedAttempt(t, m, k), failure)
	require.False(t, m.Exist(k))
	require.Zero(t, m.Count())
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			for range 20 {
				if e := m.Dispatch(k, noop); !errors.Is(e, failure) {
					t.Errorf("wrong error %v", e)
				}
			}
		})
	}
	wg.Wait()
	require.EqualValues(t, 1, calls.Load())
	require.ErrorIs(t, m.TryDispatch(k, noop), core.ErrObjectNotExist)
	require.ErrorIs(t, m.TryExecute(k, noop), core.ErrObjectNotExist)
	clock.add(100 * time.Millisecond)
	require.ErrorIs(t, failedAttempt(t, m, k), failure)
	m.Kick([]string{k.WorkerKey()}, core.Requested)
	require.ErrorIs(t, failedAttempt(t, m, k), failure)
	m.Kill(k)
	require.ErrorIs(t, failedAttempt(t, m, k), failure)
	clock.add(2 * time.Second)
	require.ErrorIs(t, failedAttempt(t, m, k), failure)
	clock.add(2 * time.Second)
	good.Store(true)
	ready(t, m, k)
	require.Zero(t, m.failures.size.Load())
	m.Kick([]string{k.WorkerKey()}, core.Requested)
	eventually(t, func() bool { return !m.Exist(k) })
	good.Store(false)
	require.ErrorIs(t, failedAttempt(t, m, k), failure)
	mu.Lock()
	require.Equal(t, []int{1, 2, 3, 4, 1, 1}, counts)
	mu.Unlock()
	m.Stop()
	require.ErrorIs(t, m.Dispatch(k, noop), core.ErrClosing)
}
func TestFailureCountCommittedAtAdmission(t *testing.T) {
	clock := newClock()
	failure := errors.New("failed")
	initGate := newGate(t)
	var attempts atomic.Int64
	seen := make(chan int, 4)
	m := failureManager(t, clock, func() error {
		if attempts.Add(1) == 2 {
			initGate.block()
		}
		return failure
	}, func(_ core.ObjectKey, n int, _ error) time.Duration { seen <- n; return 0 }, testHooks{})
	k := key("slow_retry")
	require.ErrorIs(t, failedAttempt(t, m, k), failure)
	require.Equal(t, 1, <-seen)
	clock.add(900 * time.Millisecond)
	r := make(chan error, 1)
	require.NoError(t, m.Dispatch(k, func(_ core.WrapObject, e error) { r <- e }))
	await(t, initGate.entered)
	clock.add(time.Second)
	m.sweepFailures()
	require.Zero(t, m.failures.size.Load())
	initGate.open()
	require.ErrorIs(t, <-r, failure)
	eventually(t, func() bool { return !m.Exist(k) })
	require.Equal(t, 2, <-seen)
}
func TestFailureRecordBeforeRemovalAndKickWindow(t *testing.T) {
	for _, op := range []string{"dispatch", "kick", "kill"} {
		t.Run(op, func(t *testing.T) {
			clock := newClock()
			failure := errors.New("same_error")
			sealedGate := newGate(t)
			var once atomic.Bool
			m := failureManager(t, clock, func() error { return failure }, func(core.ObjectKey, int, error) time.Duration { return time.Hour }, testHooks{boundary: func(name string, _ *worker) {
				if name == "init_sealed" && once.CompareAndSwap(false, true) {
					sealedGate.block()
				}
			}})
			k := key(op)
			require.NoError(t, m.Dispatch(k, noop))
			await(t, sealedGate.entered)
			require.EqualValues(t, 1, m.failures.size.Load())
			require.ErrorIs(t, m.Dispatch(k, noop), failure)
			require.ErrorIs(t, m.TryDispatch(k, noop), core.ErrObjectNotExist)
			if op == "kick" {
				m.Kick([]string{k.WorkerKey()}, core.Requested)
			}
			if op == "kill" {
				m.Kill(k)
			}
			sealedGate.open()
			eventually(t, func() bool { return !m.Exist(k) })
			inherited, err := m.failures.lookup(keyOf(k))
			if op == "dispatch" {
				require.ErrorIs(t, err, failure)
			} else {
				require.NoError(t, err)
				require.Equal(t, 1, inherited)
				require.ErrorIs(t, failedAttempt(t, m, k), failure)
				n, _ := readFailure(m, k)
				require.Equal(t, 2, n.count)
			}
		})
	}
}
func readFailure(m *Manager, k core.ObjectKey) (failure, bool) {
	m.failures.mu.Lock()
	defer m.failures.mu.Unlock()
	r, ok := m.failures.records[keyOf(k)]
	return r, ok
}
func TestAdmitRechecksFailureTable(t *testing.T) {
	clock := newClock()
	failure := core.ErrClosing
	g := newGate(t)
	m := failureManager(t, clock, func() error { return nil }, nil, testHooks{beforeCreate: g.block})
	k := key("late_record")
	backoffs := counterValue(t, m.metrics.dispatchErrors.WithLabelValues("backoff"))
	closings := counterValue(t, m.metrics.dispatchErrors.WithLabelValues("closing"))
	result := make(chan error, 1)
	go func() { result <- m.Dispatch(k, noop) }()
	await(t, g.entered)
	m.failures.record(keyOf(k), failureRecord(failure), time.Hour)
	g.open()
	require.ErrorIs(t, <-result, failure)
	require.Zero(t, m.Count())
	require.False(t, m.Exist(k))
	require.Equal(t, backoffs+1, counterValue(t, m.metrics.dispatchErrors.WithLabelValues("backoff")))
	require.Equal(t, closings, counterValue(t, m.metrics.dispatchErrors.WithLabelValues("closing")))
}
func failureRecord(err error) failure { return failure{count: 3, err: err, route: "away"} }
func TestFailureTableLockSamplingAndEmptyFastPaths(t *testing.T) {
	clock := newClock()
	f := &failureTable{window: time.Second, gauge: prometheus.NewGauge(prometheus.GaugeOpts{Name: "records"})}
	var samples atomic.Int64
	f.clock = func() time.Time {
		if f.mu.TryLock() {
			f.mu.Unlock()
			t.Error("clock sampled outside table lock")
		}
		samples.Add(1)
		return clock.now()
	}
	k := workerKey{"n", "k"}
	f.mu.Lock()
	await(t, async(func() { _, _ = f.lookup(k); f.delete(k); f.endBackoff(k); f.sweep() }))
	f.mu.Unlock()
	require.Zero(t, samples.Load())
	err := errors.New("record")
	f.record(k, failureRecord(err), 0)
	n, e := f.lookup(k)
	require.NoError(t, e)
	require.Equal(t, 3, n)
	original, _ := func() (failure, bool) { f.mu.Lock(); defer f.mu.Unlock(); r, ok := f.records[k]; return r, ok }()
	clock.add(500 * time.Millisecond)
	f.endBackoff(k)
	require.Equal(t, original.until, f.records[k].until)
	clock.add(time.Second)
	f.sweep()
	n, e = f.lookup(k)
	require.NoError(t, e)
	require.Zero(t, n)
	require.Nil(t, f.records)
	require.Zero(t, f.high)
	require.Zero(t, gaugeValue(t, f.gauge))
}
func TestExistingWorkerSkipsFailureTable(t *testing.T) {
	f := &fakeMO{key: key("hot")}
	m := managerFor(t, f, nil, testHooks{})
	ready(t, m, f.key)
	m.failures.record(keyOf(key("unrelated")), failureRecord(errors.New("fail")), time.Hour)
	m.failures.mu.Lock()
	result := make(chan error, 1)
	go func() {
		for range 100 {
			if err := m.Dispatch(f.key, noop); err != nil {
				result <- err
				return
			}
		}
		result <- nil
	}()
	select {
	case err := <-result:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Error("hot dispatch touched failure lock")
	}
	m.failures.mu.Unlock()
}
func TestInitFailureRevokesAllPaths(t *testing.T) {
	for _, routing := range []bool{false, true} {
		for _, op := range []string{"kick", "kill", "migrate", "stop", "none"} {
			t.Run(fmt.Sprintf("routing=%v/%s", routing, op), func(t *testing.T) {
				clock := newClock()
				g := newGate(t)
				failure := errors.New("backend")
				if routing {
					failure = fmt.Errorf("wrapped: %w", core.ErrWrongFlag)
				}
				var policyCalls atomic.Int64
				m := failureManager(t, clock, func() error { g.block(); return failure }, func(core.ObjectKey, int, error) time.Duration { policyCalls.Add(1); return time.Hour }, testHooks{})
				k := key("away")
				m.failures.record(keyOf(k), failureRecord(errors.New("old")), 0)
				result := make(chan error, 1)
				require.NoError(t, m.Dispatch(k, func(_ core.WrapObject, e error) { result <- e }))
				await(t, g.entered)
				switch op {
				case "kick":
					m.Kick([]string{k.WorkerKey()}, core.Requested)
				case "kill":
					m.Kill(k)
				case "migrate":
					m.CheckAndKickObjects(func(core.ObjectKey) bool { return false })
				case "stop":
					m.Stop()
				}
				g.open()
				require.ErrorIs(t, <-result, failure)
				eventually(t, func() bool { return !m.Exist(k) })
				rec, exists := readFailure(m, k)
				if op != "none" {
					require.False(t, exists)
				} else if routing {
					require.True(t, exists)
					require.Equal(t, 3, rec.count)
				} else {
					require.True(t, exists)
					require.Equal(t, 4, rec.count)
				}
				if routing || op == "stop" {
					require.Zero(t, policyCalls.Load())
				}
			})
		}
	}
}
func TestRoutingNilAndPanickingPolicy(t *testing.T) {
	for _, routing := range []error{core.ErrRetry, core.ErrWrongNode, core.ErrWrongFlag} {
		clock := newClock()
		var called atomic.Bool
		m := failureManager(t, clock, func() error { return fmt.Errorf("route: %w", routing) }, func(core.ObjectKey, int, error) time.Duration { called.Store(true); return time.Hour }, testHooks{})
		require.ErrorIs(t, failedAttempt(t, m, key("route")), routing)
		require.False(t, called.Load())
		require.Zero(t, m.failures.size.Load())
	}
	for _, panicPolicy := range []bool{false, true} {
		clock := newClock()
		failure := errors.New("fail")
		var policy func(core.ObjectKey, int, error) time.Duration
		if panicPolicy {
			policy = func(core.ObjectKey, int, error) time.Duration { panic("policy") }
		}
		m := failureManager(t, clock, func() error { return failure }, policy, testHooks{})
		k := key("policy")
		require.ErrorIs(t, failedAttempt(t, m, k), failure)
		require.ErrorIs(t, failedAttempt(t, m, k), failure)
		rec, ok := readFailure(m, k)
		require.Equal(t, panicPolicy, ok)
		if ok {
			require.Equal(t, 2, rec.count)
		}
	}
}
func TestFailureSweepRebuildMigrationAndRelease(t *testing.T) {
	clock := newClock()
	m := failureManager(t, clock, func() error { return nil }, nil, testHooks{})
	failure := errors.New("many")
	for i := range 1000 {
		ttl := time.Duration(0)
		if i < 10 {
			ttl = time.Hour
		}
		rec := failureRecord(failure)
		rec.route = fmt.Sprint(i)
		m.failures.record(keyOf(key(fmt.Sprint(i))), rec, ttl)
	}
	require.EqualValues(t, 1000, m.failures.size.Load())
	before := reflect.ValueOf(m.failures.records).Pointer()
	clock.add(2 * time.Second)
	m.sweepFailures()
	require.EqualValues(t, 10, m.failures.size.Load())
	require.Equal(t, 10, m.failures.high)
	require.NotEqual(t, before, reflect.ValueOf(m.failures.records).Pointer())
	for _, rec := range m.failures.records {
		require.Equal(t, 3, rec.count)
		require.ErrorIs(t, rec.err, failure)
	}
	m.CheckAndKickObjects(func(k core.ObjectKey) bool { return k.RouteKey == "0" })
	require.EqualValues(t, 1, m.failures.size.Load())
	m.failures.endBackoff(keyOf(key("0")))
	ready(t, m, key("0"))
	require.Nil(t, m.failures.records)
	require.Zero(t, m.failures.high)
	m.failures.record(keyOf(key("again")), failureRecord(failure), 0)
	m.failures.delete(keyOf(key("again")))
	require.Nil(t, m.failures.records)
	require.Zero(t, m.failures.high)
}
func TestExpiredBackoffConcurrentAdmissionIsSingleFlight(t *testing.T) {
	clock := newClock()
	g := newGate(t)
	var calls atomic.Int64
	m := failureManager(t, clock, func() error { calls.Add(1); g.block(); return nil }, nil, testHooks{})
	k := key("single")
	m.failures.record(keyOf(k), failureRecord(errors.New("past")), time.Millisecond)
	clock.add(time.Millisecond)
	var wg sync.WaitGroup
	l := newLedger()
	for range 50 {
		wg.Go(func() { id, task := l.task(); l.decide(id, m.Dispatch(k, task)) })
	}
	wg.Wait()
	await(t, g.entered)
	require.EqualValues(t, 1, calls.Load())
	g.open()
	l.audit(t)
}

func gaugeValue(t *testing.T, g prometheus.Gauge) float64 {
	t.Helper()
	metric := &dto.Metric{}
	require.NoError(t, g.Write(metric))
	return metric.GetGauge().GetValue()
}

func TestAdmissionInheritsBeforeRunnerStarts(t *testing.T) {
	clock := newClock()
	failure := errors.New("delayed_runner")
	seen := make(chan int, 1)
	m := failureManager(t, clock, func() error { return failure }, func(_ core.ObjectKey, n int, _ error) time.Duration { seen <- n; return 0 }, testHooks{})
	k := key("delayed")
	m.failures.record(keyOf(k), failureRecord(failure), 0)
	w, created, err := m.admit(k)
	require.NoError(t, err)
	require.True(t, created)
	clock.add(2 * time.Second)
	m.sweepFailures()
	require.Zero(t, m.failures.size.Load())
	require.NoError(t, w.enqueue(noop, true, true))
	go w.run()
	require.Equal(t, 4, <-seen)
	eventually(t, func() bool { return !m.Exist(k) })
}
func TestFailureRebuildConcurrentReadersAndWriters(t *testing.T) {
	clock := newClock()
	failure := errors.New("concurrent_table")
	m := failureManager(t, clock, func() error { return nil }, nil, testHooks{})
	for i := range 1000 {
		ttl := time.Duration(0)
		if i < 10 {
			ttl = time.Hour
		}
		m.failures.record(keyOf(key(fmt.Sprint(i))), failureRecord(failure), ttl)
	}
	clock.add(2 * time.Second)
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 20 {
			m.sweepFailures()
		}
	})
	for i := range 50 {
		wg.Go(func() {
			k := key(fmt.Sprintf("new_%d", i))
			m.failures.record(keyOf(k), failureRecord(failure), time.Hour)
			_, err := m.failures.lookup(keyOf(k))
			if !errors.Is(err, failure) {
				t.Errorf("record lost: %v", err)
			}
		})
	}
	wg.Wait()
	require.EqualValues(t, 60, m.failures.size.Load())
}

// 停机扫描之后失败表被清空并关闭：共享的 failure_records 指标扣回，跨过 Stop 的失败不再写入。
func TestStopClosesFailureTable(t *testing.T) {
	clock := newClock()
	failure := errors.New("down")
	m := failureManager(t, clock, func() error { return failure }, func(core.ObjectKey, int, error) time.Duration { return time.Hour }, testHooks{})
	before := gaugeValue(t, m.metrics.failures)
	require.ErrorIs(t, failedAttempt(t, m, key("a")), failure)
	require.ErrorIs(t, failedAttempt(t, m, key("b")), failure)
	require.Equal(t, before+2, gaugeValue(t, m.metrics.failures))
	m.Stop()
	require.Zero(t, m.failures.size.Load())
	require.Nil(t, m.failures.records)
	require.Equal(t, before, gaugeValue(t, m.metrics.failures))
	require.False(t, m.failures.record(keyOf(key("late")), failureRecord(failure), time.Hour))
	require.Equal(t, before, gaugeValue(t, m.metrics.failures))
}

// CheckAndKickObjects 的判断函数与 IterateShard 的回调都拿到完整的 ObjectKey，可以按 namespace 筛选；
// 失败表里的记录同样以完整的 key 询问。
func TestScanCallbacksReceiveObjectKey(t *testing.T) {
	failure := errors.New("broken")
	m := testManager(t, core.ManagedObjectFactoryFunc(func(k core.ObjectKey) core.ManagedObjectI {
		return &fakeMO{key: k, initFn: func() error {
			if k.ObjectKey == "broken" {
				return failure
			}
			return nil
		}}
	}), func(c *Config) {
		c.InitBackoff = func(core.ObjectKey, int, error) time.Duration { return time.Hour }
	}, testHooks{})
	keep := core.ObjectKey{Namespace: "keep", RouteKey: "r1", ObjectKey: "a"}
	drop := core.ObjectKey{Namespace: "drop", RouteKey: "r2", ObjectKey: "a"} // 同名对象，不同 namespace
	failedDrop := core.ObjectKey{Namespace: "drop", RouteKey: "r3", ObjectKey: "broken"}
	failedKeep := core.ObjectKey{Namespace: "keep", RouteKey: "r4", ObjectKey: "broken"}
	ready(t, m, keep)
	ready(t, m, drop)
	require.ErrorIs(t, failedAttempt(t, m, failedDrop), failure)
	require.ErrorIs(t, failedAttempt(t, m, failedKeep), failure)

	var seen []core.ObjectKey
	ran := make(chan core.ObjectKey, 2)
	m.IterateShard(0, func(k core.ObjectKey, dispatch func(core.Task) error) bool {
		seen = append(seen, k)
		if k.Namespace == "keep" {
			require.NoError(t, dispatch(func(o core.WrapObject, err error) {
				if err == nil {
					ran <- o.Key()
				}
			}))
		}
		return false
	})
	require.ElementsMatch(t, []core.ObjectKey{keep, drop}, seen)
	select {
	case got := <-ran:
		require.Equal(t, keep, got)
	case <-time.After(5 * time.Second):
		t.Fatal("filtered maintenance task did not run")
	}
	require.Empty(t, ran, "only the selected object may receive the task")

	var (
		mu    sync.Mutex
		asked []core.ObjectKey
	)
	m.CheckAndKickObjects(func(k core.ObjectKey) bool {
		mu.Lock()
		asked = append(asked, k)
		mu.Unlock()
		return k.Namespace != "drop"
	})
	require.ElementsMatch(t, []core.ObjectKey{keep, drop, failedDrop, failedKeep}, asked)
	eventually(t, func() bool { return !m.Exist(drop) })
	require.True(t, m.Exist(keep))
	_, err := m.failures.lookup(keyOf(failedDrop))
	require.NoError(t, err, "the record of a kicked key is gone")
	_, err = m.failures.lookup(keyOf(failedKeep))
	require.ErrorIs(t, err, failure, "records of other namespaces stay")
}
