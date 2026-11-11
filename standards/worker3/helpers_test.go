package worker3

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/logger"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

type gate struct {
	entered, release    chan struct{}
	enterOnce, openOnce sync.Once
}

func newGate(t *testing.T) *gate {
	g := &gate{entered: make(chan struct{}), release: make(chan struct{})}
	t.Cleanup(g.open)
	return g
}
func (g *gate) block() { g.enterOnce.Do(func() { close(g.entered) }); <-g.release }
func (g *gate) open()  { g.openOnce.Do(func() { close(g.release) }) }
func await(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("gate timed out")
	}
}
func eventually(t *testing.T, fn func() bool) {
	t.Helper()
	timeout := time.NewTimer(5 * time.Second)
	defer timeout.Stop()
	for !fn() {
		select {
		case <-timeout.C:
			t.Fatal("condition timed out")
		default:
			runtime.Gosched()
		}
	}
}
func async(fn func()) <-chan struct{} {
	done := make(chan struct{})
	go func() { defer close(done); fn() }()
	return done
}

type fakeMO struct {
	object                  fakeObject
	key                     core.ObjectKey
	initFn                  func() error
	beginFn                 func(context.Context) <-chan struct{}
	destroyFn               func(core.CloseReason) error
	tickFn                  func(int64, int64)
	initCount, destroyCount atomic.Int64
	initialized             atomic.Bool
	calls, overlaps, inside atomic.Int64
	reason                  atomic.Int64
	closeReq                atomic.Int64
	activity                atomic.Pointer[core.Activity]
	closeChecks             atomic.Int64 // CloseRequested 被调用的次数
	allowOverlap            bool
}

func (f *fakeMO) enter() func() {
	f.calls.Add(1)
	if f.inside.Add(1) > 1 && !f.allowOverlap {
		f.overlaps.Add(1)
	}
	return func() { f.inside.Add(-1) }
}
func (f *fakeMO) Key() core.ObjectKey  { return f.key }
func (f *fakeMO) Object() core.ObjectI { return &f.object }
func (f *fakeMO) Init() error {
	defer f.enter()()
	f.initCount.Add(1)
	var err error
	if f.initFn != nil {
		err = f.initFn()
	}
	if err == nil {
		f.initialized.Store(true)
	}
	return err
}
func (f *fakeMO) BeginDestroy(ctx context.Context) <-chan struct{} {
	defer f.enter()()
	if f.beginFn != nil {
		return f.beginFn(ctx)
	}
	return nil
}
func (f *fakeMO) Destroy(reason core.CloseReason) error {
	defer f.enter()()
	f.destroyCount.Add(1)
	f.reason.Store(int64(reason))
	if f.destroyFn != nil {
		return f.destroyFn(reason)
	}
	return nil
}
func (f *fakeMO) Tick(round, now int64) {
	defer f.enter()()
	if f.tickFn != nil {
		f.tickFn(round, now)
	}
}
func (f *fakeMO) CloseRequested() (core.CloseReason, bool) {
	f.closeChecks.Add(1)
	v := f.closeReq.Load()
	return core.CloseReason(v - 1), v != 0
}
func (f *fakeMO) Activity() core.Activity {
	if a := f.activity.Load(); a != nil {
		return *a
	}
	return core.Activity{}
}
func (f *fakeMO) request(reason core.CloseReason) { f.closeReq.CompareAndSwap(0, int64(reason)+1) }

type fakeObject struct{}

func (*fakeObject) Tick(int64, int64) error                              { return nil }
func (*fakeObject) Destroy(string, string, core.CloseReason) error       { return nil }
func (*fakeObject) OnConnect(core.ServerStream) core.ObjectStreamHandler { return nil }

func key(s string) core.ObjectKey {
	return core.ObjectKey{Namespace: "test", ObjectKey: s, RouteKey: s}
}
func testManager(t *testing.T, f core.ManagedObjectFactory, adjust func(*Config), hooks testHooks) *Manager {
	t.Helper()
	m := newManager(f, time.Now, hooks, func(c *Config) { c.HashMax, c.StuckThreshold = 1, 0 }, adjust)
	t.Cleanup(func() { m.Stop(); eventually(t, func() bool { return m.Count() == 0 }); m.WaitStop() })
	return m
}
func managerFor(t *testing.T, f *fakeMO, adjust func(*Config), hooks testHooks) *Manager {
	return testManager(t, core.ManagedObjectFactoryFunc(func(core.ObjectKey) core.ManagedObjectI { return f }), adjust, hooks)
}
func ready(t *testing.T, m *Manager, k core.ObjectKey) *worker {
	t.Helper()
	ch := make(chan struct{})
	require.NoError(t, m.Dispatch(k, func(_ core.WrapObject, err error) {
		if err == nil {
			close(ch)
		}
	}))
	await(t, ch)
	w, ok := m.workers.Get(keyOf(k))
	require.True(t, ok)
	eventually(t, func() bool { w.mu.Lock(); defer w.mu.Unlock(); return w.exec == idle && w.parked })
	return w
}
func stateIs(w *worker, p phase) bool { w.mu.Lock(); defer w.mu.Unlock(); return w.state == p }
func idleWorker(w *worker) bool       { w.mu.Lock(); defer w.mu.Unlock(); return w.exec == idle }
func noop(core.WrapObject, error)     {}
func maintenance(m *Manager) func(core.Task) error {
	var dispatch func(core.Task) error
	m.IterateShard(0, func(_ core.ObjectKey, d func(core.Task) error) bool { dispatch = d; return true })
	return dispatch
}

type receipt struct {
	accepted bool
	decided  bool
	calls    int
	err      error
}
type ledger struct {
	mu       sync.Mutex
	next     int
	receipts map[int]*receipt
}

func newLedger() *ledger { return &ledger{receipts: make(map[int]*receipt)} }
func (l *ledger) task() (int, core.Task) {
	l.mu.Lock()
	id := l.next
	l.next++
	l.receipts[id] = &receipt{}
	l.mu.Unlock()
	return id, func(_ core.WrapObject, err error) {
		l.mu.Lock()
		r := l.receipts[id]
		r.calls++
		r.err = err
		l.mu.Unlock()
	}
}
func (l *ledger) decide(id int, err error) {
	l.mu.Lock()
	r := l.receipts[id]
	r.accepted, r.decided = err == nil, true
	l.mu.Unlock()
}
func (l *ledger) settled() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, r := range l.receipts {
		if !r.decided || (r.accepted && r.calls == 0) {
			return false
		}
	}
	return true
}
func (l *ledger) audit(t *testing.T) {
	t.Helper()
	eventually(t, l.settled)
	l.mu.Lock()
	defer l.mu.Unlock()
	for id, r := range l.receipts {
		want := 0
		if r.accepted {
			want = 1
		}
		require.Equal(t, want, r.calls, fmt.Sprint("receipt ", id))
	}
}

type fakeClock struct{ n atomic.Int64 }

func newClock() *fakeClock               { c := &fakeClock{}; c.n.Store(time.Now().UnixNano()); return c }
func (c *fakeClock) now() time.Time      { return time.Unix(0, c.n.Load()) }
func (c *fakeClock) add(d time.Duration) { c.n.Add(int64(d)) }

var logCore, lifecycleLogs = observer.New(zap.WarnLevel)

func TestMain(m *testing.M) {
	logger.SetGlobalLogger(logger.WrapZapLogger(zap.New(logCore)))
	os.Exit(m.Run())
}
