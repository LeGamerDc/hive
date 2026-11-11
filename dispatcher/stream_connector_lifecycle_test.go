package dispatcher

import (
	"context"
	"errors"
	"testing"

	sctx "github.com/legamerdc/hive/context"
	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/provider"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
)

type lifecycleHandler struct {
	handle     func()
	disconnect func()
}

func (h *lifecycleHandler) Handle(context.Context, int32, []byte) {
	if h.handle != nil {
		h.handle()
	}
}

func (h *lifecycleHandler) Disconnect() {
	if h.disconnect != nil {
		h.disconnect()
	}
}

func streamFixture(t *testing.T) (*ManagedObject, *mockWorkerManager, *lifecycleStream) {
	t.Helper()
	mo := bareManagedObject(t, &lifecycleObject{})
	d := mo.dispatcher
	d.ctx = t.Context()
	wm := newMockWorkerManager(nil)
	d.wm = wm
	wm.addObject(mo)
	ss := &lifecycleStream{mockServerStream: newMockServerStream("test")}
	ss.ctx = sctx.WithNamespace(sctx.WithObjectKey(ss.ctx, mo.key.ObjectKey), mo.key.Namespace)
	t.Cleanup(ss.Close)
	return mo, wm, ss
}

func TestConnectConfirmsBeforeRegistration(t *testing.T) {
	for _, userConfirms := range []bool{false, true} {
		t.Run(map[bool]string{false: "automatic", true: "user"}[userConfirms], func(t *testing.T) {
			mo, _, ss := streamFixture(t)
			var messages []string
			confirmed := false
			ss.onConfirm = func(metadata.MD) error {
				require.Empty(t, mo.streams, "must not register before confirmation finishes")
				if !confirmed {
					confirmed = true
					messages = append(messages, "CONNECTED")
					return nil
				}
				return errors.New("ConfirmConnected already called")
			}
			mo.object.(*lifecycleObject).onConnect = func(ss core.ServerStream) core.ObjectStreamHandler {
				require.Equal(t, core.Activity{Kind: core.ActivityStream, Name: "connect"}, mo.Activity())
				if userConfirms {
					require.NoError(t, ss.ConfirmConnected(nil))
				}
				return nil
			}
			sent := make(chan struct{})
			ss.onHalting = func() error { messages = append(messages, "HALTING"); close(sent); return nil }
			_, err := mo.dispatcher.Connect(ss)
			require.NoError(t, err)
			require.Equal(t, []string{"CONNECTED"}, messages)
			require.Len(t, mo.streams, 1)
			require.Empty(t, mo.Activity())
			ss.finishRecv()
			waitSignal(t, mo.BeginDestroy(t.Context()))
			waitSignal(t, sent)
			require.Equal(t, []string{"CONNECTED", "HALTING"}, messages)
		})
	}
}

type taskWorkerManager struct {
	provider.WorkerManagerI
	dispatch func(core.Task) error
}

func (w *taskWorkerManager) Dispatch(_ core.ObjectKey, task core.Task) error { return w.dispatch(task) }
func (w *taskWorkerManager) TryDispatch(_ core.ObjectKey, task core.Task) error {
	return w.dispatch(task)
}
func (w *taskWorkerManager) IterateShard(_ int, fn func(core.ObjectKey, func(core.Task) error) bool) {
	fn(core.ObjectKey{}, w.dispatch)
}

func TestConnectTaskAfterCallerDisconnect(t *testing.T) {
	mo, _, ss := streamFixture(t)
	queued := make(chan core.Task, 1)
	mo.dispatcher.wm = &taskWorkerManager{dispatch: func(task core.Task) error { queued <- task; return nil }}
	returned := make(chan error, 1)
	go func() { _, err := mo.dispatcher.Connect(ss); returned <- err }()
	task := <-queued
	ss.Close()
	require.ErrorIs(t, <-returned, core.ErrRPCCallTimeout)
	// The accepted task may run after Process returned to the RPC goroutine.
	task(mo, nil)
	require.Empty(t, mo.streams)
	require.Empty(t, mo.Activity())
}

func TestConnectCanceledDuringConfirmation(t *testing.T) {
	mo, _, ss := streamFixture(t)
	want := errors.New("confirmation failed")
	ss.onConfirm = func(metadata.MD) error { ss.Close(); return want }
	_, _ = mo.dispatcher.Connect(ss)
	require.Empty(t, mo.streams)
	require.Empty(t, mo.Activity())
}

func TestConnectReturningAfterDestroy(t *testing.T) {
	mo, _, ss := streamFixture(t)
	entered, release := make(chan struct{}), make(chan struct{})
	mo.object.(*lifecycleObject).onConnect = func(core.ServerStream) core.ObjectStreamHandler {
		close(entered)
		<-release
		return nil
	}
	returned := make(chan struct{})
	go func() { _, _ = mo.dispatcher.Connect(ss); close(returned) }()
	waitSignal(t, entered)
	require.NoError(t, mo.Destroy(core.ForceKill))
	close(release)
	waitSignal(t, returned)
	require.True(t, ss.isClosed(), "late registration must close the stream")
	require.Empty(t, mo.streams)
	require.Empty(t, mo.Activity())
}

func TestStreamTokenRejectsNewInstance(t *testing.T) {
	mo, wm, ss := streamFixture(t)
	handled, disconnected := 0, 0
	mo.object.(*lifecycleObject).onConnect = func(core.ServerStream) core.ObjectStreamHandler {
		return &lifecycleHandler{
			handle: func() {
				handled++
				require.Equal(t, core.Activity{Kind: core.ActivityStream, Name: "handle", Arg: 31}, mo.Activity())
			},
			disconnect: func() {
				disconnected++
				require.Equal(t, core.Activity{Kind: core.ActivityStream, Name: "disconnect"}, mo.Activity())
			},
		}
	}
	token, err := mo.dispatcher.Connect(ss)
	require.NoError(t, err)
	token.Handle(t.Context(), 31, nil)
	token.Disconnect(ss)
	require.Equal(t, 1, handled)
	require.Equal(t, 1, disconnected)
	require.Empty(t, mo.Activity())
	require.NoError(t, mo.Destroy(core.Requested))
	next := NewManagedObject(mo.key, mo.dispatcher)
	next.object = &lifecycleObject{}
	wm.addObject(next)
	token.Handle(t.Context(), 31, nil)
	token.Disconnect(ss)
	require.Equal(t, 1, handled)
	require.Equal(t, 1, disconnected)
	require.Empty(t, next.Activity())
}

func TestDispatcherTaskActivityClearedOnPanic(t *testing.T) {
	for _, kind := range []string{"connect", "handle", "disconnect", "refresh"} {
		t.Run(kind, func(t *testing.T) {
			mo, wm, ss := streamFixture(t)
			fail := func() {
				activity := mo.Activity()
				if kind == "refresh" {
					require.Equal(t, core.ActivityRefresh, activity.Kind)
				} else {
					require.Equal(t, kind, activity.Name)
				}
				panic("callback")
			}
			token := &streamToken{d: mo.dispatcher, key: mo.key, mo: mo, oh: &lifecycleHandler{handle: fail, disconnect: fail}}
			switch kind {
			case "connect":
				mo.object.(*lifecycleObject).onConnect = func(core.ServerStream) core.ObjectStreamHandler { fail(); return nil }
				_, err := mo.dispatcher.Connect(ss)
				require.Error(t, err)
			case "handle":
				require.Panics(t, func() { token.Handle(t.Context(), 1, nil) })
			case "disconnect":
				require.Panics(t, func() { token.Disconnect(ss) })
			case "refresh":
				mo.dispatcher.om.me = newMockNodeEntry("node", "")
				mo.dispatcher.om.lock = &lifecycleLock{onRefresh: func() (bool, error) { fail(); return true, nil }}
				require.Panics(t, func() { mo.dispatcher.om.dispatchRefresh(wm, 0) })
			}
			require.Empty(t, mo.Activity())
		})
	}
}

func TestDispatcherTaskErrorsAllowNilObject(t *testing.T) {
	mo, _, ss := streamFixture(t)
	wm := &taskWorkerManager{dispatch: func(task core.Task) error { task(nil, core.ErrObjectMoved); return nil }}
	mo.dispatcher.wm = wm
	require.NotPanics(t, func() {
		_, err := mo.dispatcher.Connect(ss)
		require.ErrorIs(t, err, core.ErrObjectMoved)
		token := &streamToken{d: mo.dispatcher, key: mo.key}
		token.Handle(t.Context(), 1, nil)
		token.Disconnect(ss)
		mo.dispatcher.om.dispatchRefresh(wm, 0)
	})
	require.Empty(t, mo.Activity())
}
