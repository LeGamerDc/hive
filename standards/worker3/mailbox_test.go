package worker3

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/legamerdc/hive/core"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// INV-2：逐格检查三个队列入口；用静止 mailbox 使封口到摘除的窗口也可见。
func TestDeliveryMatrix(t *testing.T) {
	fail := errors.New("init failed")
	cases := []struct {
		name          string
		state         phase
		intake        intake
		err           error
		dispatch, try error
	}{
		{"init", initializing, open, nil, nil, nil}, {"running", running, open, nil, nil, nil},
		{"halting", halting, closing, nil, core.ErrHalting, nil},
		{"sealing", sealing, sealed, core.ErrHalting, core.ErrHalting, core.ErrObjectNotExist},
		{"bypass_wait", bypassWait, sealed, core.ErrHalting, core.ErrHalting, core.ErrObjectNotExist},
		{"await_permit", awaitPermit, sealed, core.ErrHalting, core.ErrHalting, core.ErrObjectNotExist},
		{"destroying", destroying, sealed, core.ErrHalting, core.ErrHalting, core.ErrObjectNotExist},
		{"stolen", destroying, sealed, core.ErrObjectMoved, core.ErrObjectMoved, core.ErrObjectNotExist},
		{"init_failed", finished, sealed, fail, fail, core.ErrObjectNotExist},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := &Manager{config: Config{QueueSize: 2}}
			w := newWorker(m, key(tc.name), 0)
			w.state, w.intake, w.sealErr = tc.state, tc.intake, tc.err
			if tc.intake != open {
				w.bizHint.Store(-1)
			}
			l := newLedger()
			for i := range 3 {
				id, task := l.task()
				want := tc.try
				if i == 0 {
					want = tc.dispatch
				}
				err := w.enqueue(task, i != 2, i == 0)
				require.ErrorIs(t, err, want)
				l.decide(id, err)
			}
			w.mu.Lock()
			q := w.takeAllLocked()
			w.mu.Unlock()
			failEntries(w.key, q, fail)
			l.audit(t)
		})
	}
}
func TestMailboxFullSentinelAndFIFO(t *testing.T) {
	m := &Manager{config: Config{QueueSize: 1}}
	w := newWorker(m, key("full"), 0)
	var order []int
	task := func(n int) core.Task { return func(core.WrapObject, error) { order = append(order, n) } }
	require.NoError(t, w.enqueue(task(1), true, true))
	w.mu.Lock()
	// 快速满分支必须不取 mailbox 锁。
	await(t, async(func() { require.ErrorIs(t, w.enqueue(noop, true, true), core.ErrObjectBusy) }))
	w.mu.Unlock()
	require.NoError(t, w.enqueue(task(2), false, false))
	w.mu.Lock()
	e, _ := w.queue.Pop()
	w.biz--
	w.updateHintLocked()
	w.mu.Unlock()
	e.task(nil, nil)
	require.NoError(t, w.enqueue(task(3), true, true))
	w.mu.Lock()
	w.intake = closing
	w.bizHint.Store(-1)
	w.mu.Unlock()
	require.ErrorIs(t, w.enqueue(noop, true, true), core.ErrHalting)
	w.mu.Lock()
	w.sealLocked(core.ErrHalting)
	q := w.takeAllLocked()
	w.mu.Unlock()
	require.ErrorIs(t, w.enqueue(noop, true, true), core.ErrHalting)
	require.ErrorIs(t, w.enqueue(noop, true, false), core.ErrObjectNotExist)
	failEntries(w.key, q, core.ErrHalting)
	require.Equal(t, []int{1, 2, 3}, order)
	require.EqualValues(t, -1, w.bizHint.Load())
}
func TestClosedFlagsDoNotWake(t *testing.T) {
	w := newWorker(&Manager{}, key("flags"), 0)
	for p := halting; p <= finished; p++ {
		w.state = p
		w.parked = true
		w.requestClose(core.Requested)
		w.requestTick(100)
		require.Empty(t, w.notify)
		require.False(t, w.closeSet)
		require.False(t, w.tickSet)
		require.True(t, w.parked)
	}
}
func TestNextPriorityAndTickFairness(t *testing.T) {
	w := newWorker(&Manager{config: Config{QueueSize: 8}}, key("priority"), 0)
	w.publish(&fakeMO{})
	require.NoError(t, w.enqueue(noop, true, true))
	w.requestTick(1)
	w.requestTick(100)
	w.requestTick(2)
	a := w.next(step{}, nil, nil)
	require.Equal(t, tickAction, a.action)
	require.EqualValues(t, 100, a.round)
	w.requestTick(101)
	b := w.next(a, nil, nil)
	require.Equal(t, taskAction, b.action)
	require.Equal(t, tickAction, w.next(b, nil, nil).action)
	w.requestClose(core.Migrating)
	w.requestClose(core.Requested)
	require.Equal(t, beginAction, w.next(step{}, nil, nil).action)
	require.Equal(t, core.Migrating, w.reason)
	w.requestKill()
	require.Equal(t, killAction, w.next(step{}, nil, nil).action)
}
func TestStolenReturnsBeforeAnyState(t *testing.T) {
	w := newWorker(&Manager{}, key("stolen"), 0)
	w.exec = stolen
	w.state = running
	w.mo = nil
	before := w.execSeq
	require.Equal(t, exitAction, w.next(step{action: taskAction, entry: entry{business: true}}, nil, nil).action)
	require.Equal(t, stolen, w.exec)
	require.Equal(t, before, w.execSeq)
}
func TestNilAndKeySemantics(t *testing.T) {
	f := &fakeMO{key: key("b:c")}
	m := managerFor(t, f, nil, testHooks{})
	require.Equal(t, codes.InvalidArgument, status.Code(m.Dispatch(key("nil"), nil)))
	require.Equal(t, codes.InvalidArgument, status.Code(m.TryExecute(key("nil"), nil)))
	bad := core.ObjectKey{Namespace: "a:b", ObjectKey: "c"}
	require.Equal(t, codes.InvalidArgument, status.Code(m.Dispatch(bad, noop)))
	require.False(t, m.Exist(bad))
	k := core.ObjectKey{Namespace: "a", ObjectKey: "b:c", RouteKey: "route"}
	ready(t, m, k)
	require.True(t, m.Exist(core.ObjectKey{Namespace: "a", ObjectKey: "b:c"}))
	m.Kick([]string{"malformed", "a:b:c"}, core.Requested)
	eventually(t, func() bool { return !m.Exist(k) })
	require.Equal(t, core.Requested, core.CloseReason(f.reason.Load()))
	require.ErrorIs(t, m.TryDispatch(k, noop), core.ErrObjectNotExist)
	require.ErrorIs(t, m.TryExecute(k, noop), core.ErrObjectNotExist)
	m.Stop()
	require.ErrorIs(t, m.Dispatch(k, noop), core.ErrClosing)
	require.Equal(t, 0.0, testing.AllocsPerRun(100, func() { _ = keyOf(k).Hash() }))
}
func TestSavedMaintenanceClosureAndFullQueue(t *testing.T) {
	f := &fakeMO{key: key("saved")}
	m := managerFor(t, f, func(c *Config) { c.QueueSize = 1 }, testHooks{})
	g := newGate(t)
	f.initFn = func() error { g.block(); return nil }
	l := newLedger()
	id, task := l.task()
	err := m.Dispatch(f.key, task)
	l.decide(id, err)
	require.NoError(t, err)
	await(t, g.entered)
	id, task = l.task()
	err = m.TryDispatch(f.key, task)
	l.decide(id, err)
	require.ErrorIs(t, err, core.ErrObjectBusy)
	d := maintenance(m)
	require.NotNil(t, d)
	id, task = l.task()
	err = d(task)
	l.decide(id, err)
	require.NoError(t, err)
	m.Kick([]string{f.key.WorkerKey()}, core.Requested)
	g.open()
	eventually(t, func() bool { return !m.Exist(f.key) })
	id, task = l.task()
	err = d(task)
	l.decide(id, err)
	require.ErrorIs(t, err, core.ErrObjectNotExist)
	l.audit(t)
	require.EqualValues(t, 0, f.overlaps.Load())
}
func TestHaltingRPCFloodPreservesTail(t *testing.T) {
	done := make(chan struct{})
	entered := make(chan struct{})
	f := &fakeMO{key: key("tail"), beginFn: func(context.Context) <-chan struct{} { close(entered); return done }}
	m := managerFor(t, f, func(c *Config) { c.QueueSize = 2 }, testHooks{})
	w := ready(t, m, f.key)
	d := maintenance(m)
	m.Kick([]string{f.key.WorkerKey()}, core.Migrating)
	await(t, entered)
	g := newGate(t)
	require.NoError(t, m.TryDispatch(f.key, func(core.WrapObject, error) { g.block() }))
	await(t, g.entered)
	l := newLedger()
	for range 1000 {
		id, task := l.task()
		err := m.Dispatch(f.key, task)
		l.decide(id, err)
		require.ErrorIs(t, err, core.ErrHalting)
	}
	for range 2 {
		id, task := l.task()
		err := m.TryDispatch(f.key, task)
		l.decide(id, err)
		require.NoError(t, err)
	}
	id, task := l.task()
	err := d(task)
	l.decide(id, err)
	require.NoError(t, err)
	require.ErrorIs(t, m.TryExecute(f.key, noop), core.ErrObjectNotExist)
	close(done)
	g.open()
	eventually(t, func() bool { return !m.Exist(f.key) })
	l.audit(t)
	require.True(t, stateIs(w, finished))
	require.EqualValues(t, 1, f.destroyCount.Load())
	require.EqualValues(t, 0, f.overlaps.Load())
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, r := range l.receipts {
		if r.accepted {
			require.NoError(t, r.err)
		}
	}
}
func TestHaltingDeadlineCheckedBeforeEveryEntry(t *testing.T) {
	f := &fakeMO{key: key("deadline")}
	var ctx context.Context
	begin := make(chan struct{})
	f.beginFn = func(c context.Context) <-chan struct{} { ctx = c; close(begin); return make(chan struct{}) }
	m := managerFor(t, f, func(c *Config) { c.BeginDestroyTimeout = 50 * time.Millisecond }, testHooks{})
	w := ready(t, m, f.key)
	start := time.Now()
	m.Kick([]string{f.key.WorkerKey()}, core.Requested)
	await(t, begin)
	g := newGate(t)
	require.NoError(t, m.TryDispatch(f.key, func(core.WrapObject, error) { g.block() }))
	await(t, g.entered)
	state := make(chan bool, 1)
	require.NoError(t, m.TryDispatch(f.key, func(core.WrapObject, error) { state <- stateIs(w, sealing) }))
	await(t, ctx.Done())
	require.GreaterOrEqual(t, time.Since(start), 50*time.Millisecond)
	g.open()
	require.True(t, <-state, "deadline must seal even with a queued tail")
}
