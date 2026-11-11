package worker3

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/legamerdc/hive/core"
	"github.com/stretchr/testify/require"
)

func TestInitFailuresAndPanics(t *testing.T) {
	for _, mode := range []string{"error", "factory_panic", "init_panic", "nil_factory_result"} {
		t.Run(mode, func(t *testing.T) {
			failure := errors.New("storage failed")
			g := newGate(t)
			f := &fakeMO{key: key(mode)}
			f.initFn = func() error {
				g.block()
				if mode == "init_panic" {
					panic("init")
				}
				return failure
			}
			m := testManager(t, core.ManagedObjectFactoryFunc(func(core.ObjectKey) core.ManagedObjectI {
				if mode == "factory_panic" {
					g.block()
					panic("factory")
				}
				if mode == "nil_factory_result" {
					g.block()
					return nil
				}
				return f
			}), nil, testHooks{})
			l := newLedger()
			for range 10 {
				id, task := l.task()
				err := m.Dispatch(f.key, task)
				l.decide(id, err)
				require.NoError(t, err)
			}
			await(t, g.entered)
			require.ErrorIs(t, m.TryExecute(f.key, noop), core.ErrObjectNotExist)
			m.Tick(0, 3)
			g.open()
			eventually(t, func() bool { return m.Count() == 0 })
			l.audit(t)
			want := failure
			if mode != "error" {
				want = core.ErrServerPanic
			}
			l.mu.Lock()
			defer l.mu.Unlock()
			for _, r := range l.receipts {
				require.ErrorIs(t, r.err, want)
			}
			require.Zero(t, f.destroyCount.Load())
		})
	}
}
func TestInitErrorCompletionDoesNotHoldLifecycle(t *testing.T) {
	initGate := newGate(t)
	errorGate := newGate(t)
	var attempts atomic.Int64
	f := &fakeMO{key: key("blocked_error"), initFn: func() error { initGate.block(); return errors.New("failure") }}
	m := testManager(t, core.ManagedObjectFactoryFunc(func(k core.ObjectKey) core.ManagedObjectI {
		if attempts.Add(1) == 1 {
			return f
		}
		return &fakeMO{key: k}
	}), nil, testHooks{})
	require.NoError(t, m.Dispatch(f.key, func(_ core.WrapObject, err error) {
		if err != nil {
			errorGate.block()
		}
	}))
	await(t, initGate.entered)
	l := newLedger()
	id, task := l.task()
	err := m.TryDispatch(f.key, task)
	l.decide(id, err)
	require.NoError(t, err)
	initGate.open()
	await(t, errorGate.entered)
	require.False(t, m.Exist(f.key))
	require.Zero(t, m.Count())
	ready(t, m, f.key)
	require.EqualValues(t, 2, attempts.Load())
	errorGate.open()
	l.audit(t)
}
func TestBeginAndDestroyFailures(t *testing.T) {
	for _, mode := range []string{"begin_panic", "begin_nil", "destroy_panic", "destroy_error"} {
		t.Run(mode, func(t *testing.T) {
			f := &fakeMO{key: key(mode)}
			if mode == "begin_panic" {
				f.beginFn = func(context.Context) <-chan struct{} { panic("begin") }
			}
			f.destroyFn = func(core.CloseReason) error {
				if mode == "destroy_panic" {
					panic("destroy")
				}
				if mode == "destroy_error" {
					return errors.New("save")
				}
				return nil
			}
			m := managerFor(t, f, nil, testHooks{})
			ready(t, m, f.key)
			m.Kick([]string{f.key.WorkerKey()}, core.Requested)
			eventually(t, func() bool { return m.Count() == 0 })
			require.EqualValues(t, 1, f.destroyCount.Load())
			require.Empty(t, m.destroySem)
		})
	}
}
func TestRequestedAndExternalReason(t *testing.T) {
	for _, external := range []bool{false, true} {
		t.Run(map[bool]string{false: "requested", true: "external_first"}[external], func(t *testing.T) {
			f := &fakeMO{key: key("requested")}
			m := managerFor(t, f, nil, testHooks{})
			w := ready(t, m, f.key)
			g := newGate(t)
			require.NoError(t, m.Dispatch(f.key, func(core.WrapObject, error) { f.request(core.Requested); g.block() }))
			await(t, g.entered)
			next := make(chan bool, 1)
			require.NoError(t, m.TryDispatch(f.key, func(core.WrapObject, error) { next <- stateIs(w, sealing) || stateIs(w, halting) }))
			if external {
				m.Kick([]string{f.key.WorkerKey()}, core.Migrating)
			}
			g.open()
			require.True(t, <-next)
			eventually(t, func() bool { return !m.Exist(f.key) })
			want := core.Requested
			if external {
				want = core.Migrating
			}
			require.EqualValues(t, want, f.reason.Load())
		})
	}
}
func TestTaskPanicAndBypassPanicRequest(t *testing.T) {
	f := &fakeMO{key: key("panic")}
	m := managerFor(t, f, nil, testHooks{})
	ready(t, m, f.key)
	require.NoError(t, m.Dispatch(f.key, func(core.WrapObject, error) { panic("task") }))
	ready(t, m, f.key)
	// bypass 的 panic 原样传播给调用方（不转成返回值，否则调用方会回落到 Dispatch 再执行一次）；
	// 关闭请求的收尾仍然执行。
	require.PanicsWithValue(t, "bypass", func() {
		_ = m.TryExecute(f.key, func(core.WrapObject, error) { f.request(core.Requested); panic("bypass") })
	})
	eventually(t, func() bool { return !m.Exist(f.key) })
	require.EqualValues(t, core.Requested, f.reason.Load())
}
func TestNormalCloseWaitsBypassAfterSealing(t *testing.T) {
	f := &fakeMO{key: key("bypass")}
	m := managerFor(t, f, nil, testHooks{})
	w := ready(t, m, f.key)
	g := newGate(t)
	result := make(chan error, 1)
	bypassDone := async(func() {
		result <- m.TryExecute(f.key, func(core.WrapObject, error) { g.block(); result <- m.Dispatch(f.key, noop) })
	})
	await(t, g.entered)
	m.Kick([]string{f.key.WorkerKey()}, core.Requested)
	eventually(t, func() bool { return stateIs(w, bypassWait) })
	require.Zero(t, f.destroyCount.Load())
	require.ErrorIs(t, m.TryExecute(f.key, noop), core.ErrObjectNotExist)
	g.open()
	require.ErrorIs(t, <-result, core.ErrHalting)
	require.NoError(t, <-result)
	await(t, bypassDone)
	eventually(t, func() bool { return !m.Exist(f.key) })
}
func TestDestroyRetainsIdentityAndNoNewInit(t *testing.T) {
	f := &fakeMO{key: key("identity")}
	m := managerFor(t, f, nil, testHooks{})
	w := ready(t, m, f.key)
	g := newGate(t)
	f.destroyFn = func(core.CloseReason) error { g.block(); return nil }
	m.Kick([]string{f.key.WorkerKey()}, core.Requested)
	await(t, g.entered)
	require.True(t, m.Exist(f.key))
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			for range 20 {
				if e := m.Dispatch(f.key, noop); !errors.Is(e, core.ErrHalting) {
					t.Errorf("dispatch: %v", e)
				}
			}
		})
	}
	wg.Wait()
	require.EqualValues(t, 1, f.initCount.Load())
	g.open()
	eventually(t, func() bool { return !m.Exist(f.key) })
	// 人工替换只用于按身份摘除的不变量，旧 worker 不能删掉替代物。
	replacement := newWorker(m, f.key, 0)
	m.workers.Set(keyOf(f.key), replacement)
	m.live.Add(1)
	m.remove(w)
	current, ok := m.workers.Get(keyOf(f.key))
	require.True(t, ok)
	require.Same(t, replacement, current)
	m.remove(replacement)
}
func TestCloseDuringInitAndThousandQueued(t *testing.T) {
	for _, mode := range []string{"kick", "stop", "kill"} {
		t.Run(mode, func(t *testing.T) {
			f := &fakeMO{key: key(mode)}
			m := managerFor(t, f, func(c *Config) { c.QueueSize = 1100 }, testHooks{})
			g := newGate(t)
			f.initFn = func() error { g.block(); return nil }
			l := newLedger()
			for range 1000 {
				id, task := l.task()
				err := m.Dispatch(f.key, task)
				l.decide(id, err)
				require.NoError(t, err)
			}
			await(t, g.entered)
			for i := range 100 {
				m.Tick(0, int64(i))
			}
			switch mode {
			case "kick":
				m.Kick([]string{f.key.WorkerKey()}, core.Migrating)
			case "stop":
				m.Stop()
			case "kill":
				m.Kill(f.key)
			}
			g.open()
			eventually(t, func() bool { return m.Count() == 0 })
			l.audit(t)
			require.EqualValues(t, 1, f.destroyCount.Load())
			l.mu.Lock()
			defer l.mu.Unlock()
			for _, r := range l.receipts {
				if mode == "kill" {
					require.ErrorIs(t, r.err, core.ErrObjectMoved)
				} else {
					require.NoError(t, r.err)
				}
			}
		})
	}
}
