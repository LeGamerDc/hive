package dispatcher

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/internal/metrics"
	"github.com/legamerdc/hive/logger"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

var logCore, lifecycleLogs = observer.New(zap.WarnLevel)

func TestMain(m *testing.M) {
	// Install once before any background goroutines start. Swapping the global
	// logger inside a test would race with other tests' lifecycle goroutines.
	logger.SetGlobalLogger(logger.WrapZapLogger(zap.New(logCore)))
	os.Exit(m.Run())
}

func waitSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for signal")
	}
}

type lifecycleObject struct {
	tick      func() error
	destroy   func(core.CloseReason) error
	onConnect func(core.ServerStream) core.ObjectStreamHandler
}

func (o *lifecycleObject) Tick(int64, int64) error {
	if o.tick != nil {
		return o.tick()
	}
	return nil
}

func (o *lifecycleObject) Destroy(_, _ string, reason core.CloseReason) error {
	if o.destroy != nil {
		return o.destroy(reason)
	}
	return nil
}

func (o *lifecycleObject) OnConnect(ss core.ServerStream) core.ObjectStreamHandler {
	if o.onConnect != nil {
		return o.onConnect(ss)
	}
	return nil
}

type objectInitFunc func(string, string) (core.ObjectI, error)

func (f objectInitFunc) InitObject(ns, key string) (core.ObjectI, error) { return f(ns, key) }

type lifecycleStream struct {
	*mockServerStream
	onClose   func()
	onHalting func() error
	onConfirm func(metadata.MD) error
}

func (s *lifecycleStream) Close() {
	if s.onClose != nil {
		s.onClose()
	}
	s.mockServerStream.Close()
}

func (s *lifecycleStream) Halting() error {
	if s.onHalting != nil {
		return s.onHalting()
	}
	return s.mockServerStream.Halting()
}

func (s *lifecycleStream) ConfirmConnected(md metadata.MD) error {
	if s.onConfirm != nil {
		return s.onConfirm(md)
	}
	return nil
}

type lifecycleLock struct {
	*mockDistributedLock
	onRelease func() (bool, error)
	onRefresh func() (bool, error)
}

func (l *lifecycleLock) Release(ns, key, holder string) (bool, error) {
	if l.onRelease != nil {
		return l.onRelease()
	}
	return l.mockDistributedLock.Release(ns, key, holder)
}

func (l *lifecycleLock) Refresh(ns, key, holder string, ttl time.Duration) (bool, error) {
	if l.onRefresh != nil {
		return l.onRefresh()
	}
	return l.mockDistributedLock.Refresh(ns, key, holder, ttl)
}

func bareManagedObject(t *testing.T, obj core.ObjectI) *ManagedObject {
	t.Helper()
	mo := NewManagedObject(core.ObjectKey{Namespace: t.Name(), ObjectKey: "object"},
		&Dispatcher{om: &ObjectManager{config: DefaultOptions()}})
	mo.object = obj
	return mo
}

func TestManagedObjectTickCloseResult(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
		warn bool
	}{
		{"success", nil, false, false},
		{"ordinary", errors.New("tick failure"), false, true},
		{"close success", core.CloseObject(nil), true, false},
		{"close error", fmt.Errorf("wrapped: %w", core.CloseObject(core.ErrRetry)), true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mo := bareManagedObject(t, &lifecycleObject{tick: func() error { return tc.err }})
			mo.Tick(1, 1)
			reason, ok := mo.CloseRequested()
			require.Equal(t, tc.want, ok)
			if ok {
				require.Equal(t, core.Requested, reason)
			}
			logs := lifecycleLogs.FilterMessage("object tick failed").FilterField(zap.String("key", mo.Key().String()))
			require.Equal(t, tc.warn, logs.Len() > 0)
		})
	}
}

func TestManagedObjectInitCloseResultAndNilObject(t *testing.T) {
	for _, stateful := range []bool{false, true} {
		for _, tc := range []struct {
			name string
			err  error
			want error
		}{
			{"nil object", nil, nil},
			{"close success", core.CloseObject(nil), nil},
			{"close error", core.CloseObject(core.ErrRetry), core.ErrRetry},
		} {
			t.Run(fmt.Sprintf("%t/%s", stateful, tc.name), func(t *testing.T) {
				mo := bareManagedObject(t, nil)
				om := mo.dispatcher.om
				om.objectInit = objectInitFunc(func(string, string) (core.ObjectI, error) { return nil, tc.err })
				lock := newMockDistributedLock() // Inject an invalid factory result, including rollback.
				if stateful {
					om.lock = lock
					om.me = newMockNodeEntry("node", "")
					om.hash.Store(newMockHashring(om.me))
				}
				err := mo.Init()
				if tc.want != nil {
					require.Same(t, tc.want, err)
				} else {
					require.Equal(t, codes.FailedPrecondition, status.Code(err))
				}
				require.Nil(t, mo.Object())
				_, requested := mo.CloseRequested()
				require.False(t, requested)
				holder, err := lock.GetHolder(mo.key.Namespace, mo.key.ObjectKey)
				require.NoError(t, err)
				require.Empty(t, holder, "failed initialization must release ownership")
			})
		}
	}
}

func TestNewDispatcherRequiresObjectInit(t *testing.T) {
	creator, _ := mockWorkerManagerCreator()
	_, err := NewDispatcher(t.Context(), WithWorkerManagerCreator(creator))
	require.ErrorContains(t, err, "ObjectInit is required")
}

func TestManagedObjectDestroyReentrantStream(t *testing.T) {
	obj := &lifecycleObject{}
	mo := bareManagedObject(t, obj)
	ss := &lifecycleStream{mockServerStream: newMockServerStream("reentrant")}
	ss.onClose = func() { mo.UnregisterStream(ss) }
	mo.RegisterStream(ss)
	done := make(chan struct{})
	go func() {
		_ = mo.Destroy(core.ForceKill)
		// Late registration must also call Close outside the metadata lock.
		mo.RegisterStream(ss)
		close(done)
	}()
	waitSignal(t, done)
	require.Empty(t, mo.streams)
	require.Same(t, obj, mo.Object())
	require.True(t, ss.isClosed())
}

func TestManagedObjectDestroyIndependentRecovery(t *testing.T) {
	for _, userPanic := range []bool{false, true} {
		t.Run(fmt.Sprint(userPanic), func(t *testing.T) {
			var order []string
			mo := bareManagedObject(t, &lifecycleObject{destroy: func(reason core.CloseReason) error {
				require.Equal(t, core.ForceKill, reason)
				order = append(order, "object")
				if userPanic {
					panic("user destroy")
				}
				return errors.New("save failed")
			}})
			mo.dispatcher.om.me = newMockNodeEntry("node", "")
			mo.dispatcher.om.lock = &lifecycleLock{onRelease: func() (bool, error) {
				order = append(order, "release")
				panic("release")
			}}
			mo.RegisterStream(&lifecycleStream{mockServerStream: newMockServerStream("panic"), onClose: func() {
				order = append(order, "stream panic")
				panic("close")
			}})
			mo.RegisterStream(&lifecycleStream{mockServerStream: newMockServerStream("next"), onClose: func() {
				order = append(order, "stream next")
			}})
			require.NoError(t, mo.Destroy(core.ForceKill))
			require.NoError(t, mo.Destroy(core.ForceKill))
			require.Equal(t, []string{"stream panic", "stream next", "object", "release"}, order)
			logs := lifecycleLogs.FilterMessage("object destroy failed").FilterField(zap.String("key", mo.Key().String())).All()
			require.NotEmpty(t, logs)
			require.Equal(t, "force_kill", logs[len(logs)-1].ContextMap()["reason"])
			require.NotEmpty(t, logs[len(logs)-1].ContextMap()["error"])
		})
	}
}

func TestManagedObjectConcurrentMetadata(t *testing.T) {
	mo := bareManagedObject(t, &lifecycleObject{})
	mo.RequestClose(core.Migrating) // The first request must win, including zero-valued reasons.
	start := make(chan struct{})
	var wg sync.WaitGroup
	name := "/test.Service/Method"
	for range 4 {
		wg.Go(func() {
			<-start
			for range 1000 {
				mo.RequestClose(core.Requested)
				mo.SetActivity(core.ActivityRPC, &name, 42)
				_ = mo.Activity()
				mo.ClearActivity()
				_, _ = mo.CloseRequested()
				_ = mo.Object()
			}
		})
	}
	for range 2 {
		wg.Go(func() {
			<-start
			for range 100 {
				ss := newMockServerStream("concurrent")
				mo.RegisterStream(ss)
				mo.UnregisterStream(ss)
			}
		})
	}
	wg.Go(func() { <-start; _ = mo.Destroy(core.ForceKill) })
	close(start)
	wg.Wait()
	reason, ok := mo.CloseRequested()
	require.True(t, ok)
	require.Equal(t, core.Migrating, reason)
	mo.SetActivity(core.ActivityStream, &handleActivity, 7)
	require.Equal(t, core.Activity{Kind: core.ActivityStream, Name: "handle", Arg: 7}, mo.Activity())
	mo.ClearActivity()
	require.Empty(t, mo.Activity())
	mo.RequestClose(core.Shutdown)
	reason, _ = mo.CloseRequested()
	require.Equal(t, core.Migrating, reason)
}

func TestBeginDestroyBlockedSend(t *testing.T) {
	for _, allReceived := range []bool{false, true} {
		t.Run(fmt.Sprint(allReceived), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mo := bareManagedObject(t, &lifecycleObject{})
				entered, release, sent := make(chan struct{}), make(chan struct{}), make(chan struct{})
				ss := &lifecycleStream{mockServerStream: newMockServerStream("blocked")}
				ss.onHalting = func() error { close(entered); <-release; close(sent); return nil }
				var once sync.Once
				ss.onClose = func() { once.Do(func() { close(release) }) }
				mo.RegisterStream(ss)
				other := newMockServerStream("already received")
				other.finishRecv()
				mo.RegisterStream(other)
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				counter := metrics.ObjectHaltingTimeoutTotal.WithLabelValues(mo.key.Namespace)
				before := counterValue(t, counter)
				done := mo.BeginDestroy(ctx)
				waitSignal(t, entered)
				// The blocked send must not hold back HALTING for the other stream.
				waitSignal(t, other.haltDone)
				synctest.Wait()
				select {
				case <-done:
					t.Fatal("must wait for the blocked stream's RecvDone or deadline")
				default:
				}
				if allReceived {
					ss.finishRecv()
				}
				waitSignal(t, done)
				if allReceived {
					require.NoError(t, ctx.Err())
					require.Equal(t, before, counterValue(t, counter))
				} else {
					require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
					require.Equal(t, before+1, counterValue(t, counter))
				}
				select {
				case <-sent:
					t.Fatal("send should still be blocked when done closes")
				default:
				}
				require.NoError(t, mo.Destroy(core.Requested))
				waitSignal(t, sent)
			})
		})
	}
}

// A canceled halting ctx means the caller stopped waiting on purpose (Kill):
// done still closes, but it is not counted as a halting timeout.
func TestBeginDestroyCanceledIsNotATimeout(t *testing.T) {
	mo := bareManagedObject(t, &lifecycleObject{})
	mo.RegisterStream(newMockServerStream("never finishes receiving"))
	counter := metrics.ObjectHaltingTimeoutTotal.WithLabelValues(mo.key.Namespace)
	before := counterValue(t, counter)
	ctx, cancel := context.WithCancel(t.Context())
	done := mo.BeginDestroy(ctx)
	select {
	case <-done:
		t.Fatal("done must wait for RecvDone or the end of ctx")
	default:
	}
	cancel()
	waitSignal(t, done)
	require.Equal(t, before, counterValue(t, counter))
}

// A custom stream whose accessor panics must fail BeginDestroy on the caller's
// goroutine (where the worker recovers it), not in a background goroutine where
// nothing could recover it. No HALTING is sent in that case.
func TestBeginDestroyAccessorPanicStaysOnCaller(t *testing.T) {
	mo := bareManagedObject(t, &lifecycleObject{})
	healthy := newMockServerStream("healthy")
	mo.RegisterStream(healthy)
	mo.RegisterStream(panicContextStream{newMockServerStream("broken")})
	require.Panics(t, func() { mo.BeginDestroy(t.Context()) })
	select {
	case <-healthy.haltDone:
		t.Fatal("no HALTING may be sent when BeginDestroy fails")
	default:
	}
}

// panicContextStream has no RecvDone, so BeginDestroy falls back to Context().
type panicContextStream struct{ inner *mockServerStream }

func (panicContextStream) Context() context.Context { panic("broken stream") }
func (s panicContextStream) Send(c context.Context, a int32, d []byte) error {
	return s.inner.Send(c, a, d)
}
func (s panicContextStream) ConfirmConnected(md metadata.MD) error {
	return s.inner.ConfirmConnected(md)
}
func (s panicContextStream) Halting() error { return s.inner.Halting() }
func (s panicContextStream) Close()         { s.inner.Close() }

func TestBeginDestroyRecoversEachSend(t *testing.T) {
	mo := bareManagedObject(t, &lifecycleObject{})
	ss := &lifecycleStream{mockServerStream: newMockServerStream("panic"), onHalting: func() error { panic("halting") }}
	ss.finishRecv()
	next := newMockServerStream("next")
	next.finishRecv()
	mo.RegisterStream(ss)
	mo.RegisterStream(next)
	waitSignal(t, mo.BeginDestroy(t.Context()))
	waitSignal(t, next.haltDone)
}

func TestActivityNoAllocations(t *testing.T) {
	mo := new(ManagedObject)
	name := "/test.Service/Method"
	require.Zero(t, testing.AllocsPerRun(1000, func() {
		mo.SetActivity(core.ActivityRPC, &name, 0)
		mo.ClearActivity()
	}))
}

func counterValue(t *testing.T, c prometheus.Counter) float64 {
	t.Helper()
	var metric dto.Metric
	require.NoError(t, c.Write(&metric))
	return metric.GetCounter().GetValue()
}
