package worker3

import (
	"context"
	"sync"
	"testing"

	"github.com/legamerdc/hive/core"
	"github.com/stretchr/testify/require"
)

func TestKillStealsCallbackAndWakesSilently(t *testing.T) {
	for _, kind := range []string{"task", "maintenance", "tick"} {
		t.Run(kind, func(t *testing.T) {
			f := &fakeMO{key: key(kind), allowOverlap: true}
			exited := make(chan struct{})
			m := managerFor(t, f, nil, testHooks{boundary: func(name string, _ *worker) {
				if name == "stolen_exit" {
					close(exited)
				}
			}})
			w := ready(t, m, f.key)
			g := newGate(t)
			returned := make(chan struct{})
			blocked := func(core.WrapObject, error) { defer close(returned); defer f.enter()(); g.block() }
			switch kind {
			case "task":
				require.NoError(t, m.Dispatch(f.key, blocked))
			case "maintenance":
				require.NoError(t, maintenance(m)(blocked))
			case "tick":
				f.tickFn = func(int64, int64) { g.block(); close(returned) }
				m.Tick(0, 1)
			}
			await(t, g.entered)
			l := newLedger()
			for range 10 {
				id, task := l.task()
				err := m.TryDispatch(f.key, task)
				l.decide(id, err)
				require.NoError(t, err)
			}
			// 窃取之后直到完成 Kill 才放行原回调。
			m.Kill(f.key)
			require.False(t, m.Exist(f.key))
			require.EqualValues(t, 1, f.destroyCount.Load())
			require.EqualValues(t, core.ForceKill, f.reason.Load())
			l.audit(t)
			before, checks := f.calls.Load(), f.closeChecks.Load()
			g.open()
			await(t, returned)
			// 等原 runner 真正走完「回到锁内看到 stolen → 返回」，再断言它没有碰过对象。
			await(t, exited)
			w.mu.Lock()
			require.Equal(t, stolen, w.exec)
			w.mu.Unlock()
			require.Equal(t, before, f.calls.Load())
			require.Equal(t, checks, f.closeChecks.Load())
		})
	}
}
func TestKillDoesNotWaitErrorCallbacks(t *testing.T) {
	for _, steal := range []bool{false, true} {
		t.Run(map[bool]string{false: "flag", true: "steal"}[steal], func(t *testing.T) {
			f := &fakeMO{key: key("error_block"), allowOverlap: true}
			m := managerFor(t, f, nil, testHooks{})
			g := newGate(t)
			errorGate := newGate(t)
			if !steal {
				f.initFn = func() error { g.block(); return nil }
			}
			require.NoError(t, m.Dispatch(f.key, func(_ core.WrapObject, err error) {
				if err == nil && steal {
					g.block()
				}
			}))
			await(t, g.entered)
			require.NoError(t, m.TryDispatch(f.key, func(_ core.WrapObject, err error) {
				if err != nil {
					errorGate.block()
				}
			}))
			l := newLedger()
			id, task := l.task()
			err := m.TryDispatch(f.key, task)
			l.decide(id, err)
			require.NoError(t, err)
			await(t, async(func() { m.Kill(f.key) }))
			if !steal {
				g.open()
			}
			await(t, errorGate.entered)
			eventually(t, func() bool { return !m.Exist(f.key) })
			require.EqualValues(t, 1, f.destroyCount.Load())
			errorGate.open()
			g.open()
			l.audit(t)
		})
	}
}
func TestKillBypassDoesNotWaitAndBindsOldInstance(t *testing.T) {
	for _, where := range []string{"idle", "task", "bypass_wait"} {
		t.Run(where, func(t *testing.T) {
			f := &fakeMO{key: key(where), allowOverlap: true}
			next := &fakeMO{key: f.key}
			var mu sync.Mutex
			factory := f
			m := testManager(t, core.ManagedObjectFactoryFunc(func(core.ObjectKey) core.ManagedObjectI { mu.Lock(); defer mu.Unlock(); return factory }), nil, testHooks{})
			w := ready(t, m, f.key)
			bypassGate := newGate(t)
			bypassReturned := async(func() {
				_ = m.TryExecute(f.key, func(core.WrapObject, error) { bypassGate.block(); f.request(core.Requested) })
			})
			await(t, bypassGate.entered)
			var taskGate *gate
			if where == "task" {
				taskGate = newGate(t)
				require.NoError(t, m.Dispatch(f.key, func(core.WrapObject, error) { taskGate.block() }))
				await(t, taskGate.entered)
			}
			if where == "bypass_wait" {
				m.Kick([]string{f.key.WorkerKey()}, core.Migrating)
				eventually(t, func() bool { return stateIs(w, bypassWait) })
			}
			await(t, async(func() { m.Kill(f.key) }))
			eventually(t, func() bool { return !m.Exist(f.key) })
			require.EqualValues(t, core.ForceKill, f.reason.Load())
			require.Empty(t, m.destroySem)
			mu.Lock()
			factory = next
			mu.Unlock()
			ready(t, m, f.key)
			bypassGate.open()
			await(t, bypassReturned)
			if taskGate != nil {
				taskGate.open()
			}
			require.True(t, m.Exist(f.key))
			require.Zero(t, next.destroyCount.Load())
		})
	}
}
func TestKillPinnedLifecycle(t *testing.T) {
	for _, where := range []string{"init_failure", "begin", "destroy"} {
		t.Run(where, func(t *testing.T) {
			f := &fakeMO{key: key(where)}
			m := managerFor(t, f, nil, testHooks{})
			g := newGate(t)
			if where == "init_failure" {
				f.initFn = func() error { g.block(); return core.ErrWrongNode }
				require.NoError(t, m.Dispatch(f.key, noop))
			} else {
				ready(t, m, f.key)
				if where == "begin" {
					f.beginFn = func(context.Context) <-chan struct{} { g.block(); return nil }
				} else {
					f.destroyFn = func(core.CloseReason) error { g.block(); return nil }
				}
				m.Kick([]string{f.key.WorkerKey()}, core.Requested)
			}
			await(t, g.entered)
			await(t, async(func() { m.Kill(f.key) }))
			g.open()
			eventually(t, func() bool { return !m.Exist(f.key) })
			if where == "init_failure" {
				require.Zero(t, f.destroyCount.Load())
			} else {
				require.EqualValues(t, 1, f.destroyCount.Load())
				reason := core.ForceKill
				if where == "destroy" {
					reason = core.Requested
				}
				require.EqualValues(t, reason, f.reason.Load())
			}
		})
	}
}
func TestKillBeforeBypassWait(t *testing.T) {
	// sealing 排空后尚未发布 stealable；kill 检查不能与发布分成两个临界区。
	w := newWorker(&Manager{}, key("handoff"), 0)
	w.state = sealing
	w.exec = idle
	w.sealLocked(core.ErrHalting)
	w.bypass.Begin()
	require.True(t, w.bypass.Inc())
	w.bypass.End()
	w.requestKill()
	next := w.next(step{}, nil, nil)
	require.Equal(t, killAction, next.action)
	require.Equal(t, destroying, w.state)
	w.bypass.Done()
}
func TestKillRacesExactlyOnce(t *testing.T) {
	for _, where := range []string{"task", "bypass"} {
		t.Run(where, func(t *testing.T) {
			var objects sync.Map
			m := testManager(t, core.ManagedObjectFactoryFunc(func(k core.ObjectKey) core.ManagedObjectI {
				f := &fakeMO{key: k, allowOverlap: true}
				objects.Store(k.ObjectKey, f)
				return f
			}), nil, testHooks{})
			for i := range 1000 {
				k := key(string(rune(i + 100)))
				w := ready(t, m, k)
				entered, release := make(chan struct{}), make(chan struct{})
				blocked := func(core.WrapObject, error) { close(entered); <-release }
				if where == "task" {
					require.NoError(t, m.Dispatch(k, blocked))
				} else {
					go func() { _ = m.TryExecute(k, blocked) }()
				}
				await(t, entered)
				if where == "bypass" {
					m.Kick([]string{k.WorkerKey()}, core.Requested)
					eventually(t, func() bool { return stateIs(w, bypassWait) })
				}
				var wg sync.WaitGroup
				wg.Go(func() { m.Kill(k) })
				wg.Go(func() { m.Kill(k) })
				close(release)
				wg.Wait()
				eventually(t, func() bool { return !m.Exist(k) })
				raw, _ := objects.Load(k.ObjectKey)
				require.EqualValues(t, 1, raw.(*fakeMO).destroyCount.Load())
			}
		})
	}
}
