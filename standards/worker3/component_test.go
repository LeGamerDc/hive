package worker3

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sctx "github.com/legamerdc/hive/context"
	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/dispatcher"
	"github.com/legamerdc/hive/middleware/server"
	"github.com/legamerdc/hive/provider"
	_ "github.com/legamerdc/hive/standards/worker" // 验证与 v1 同时链接时复用 collector。
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type userObject struct {
	destroyed atomic.Int64
	reason    atomic.Int64
	tick      func() error
	connect   func(core.ServerStream) core.ObjectStreamHandler
}

func (o *userObject) Destroy(_, _ string, r core.CloseReason) error {
	o.reason.Store(int64(r))
	o.destroyed.Add(1)
	return nil
}
func (o *userObject) Tick(int64, int64) error {
	if o.tick != nil {
		return o.tick()
	}
	return nil
}
func (o *userObject) OnConnect(s core.ServerStream) core.ObjectStreamHandler {
	if o.connect != nil {
		return o.connect(s)
	}
	return nil
}

type objectInitFunc func(string, string) (core.ObjectI, error)

func (f objectInitFunc) InitObject(ns, k string) (core.ObjectI, error) { return f(ns, k) }
func component(t *testing.T, init objectInitFunc, opts ...dispatcher.Option) (*dispatcher.Dispatcher, *Manager) {
	t.Helper()
	var m *Manager
	options := []dispatcher.Option{dispatcher.WithObjectInit(init), dispatcher.WithWorkerManagerCreator(func(f core.ManagedObjectFactory) provider.WorkerManagerI {
		m = New(f, func(c *Config) { c.HashMax, c.StuckThreshold, c.BeginDestroyTimeout = 1, 0, 100*time.Millisecond })
		return m
	})}
	options = append(options, opts...)
	d, err := dispatcher.NewDispatcher(context.Background(), options...)
	require.NoError(t, err)
	t.Cleanup(d.Close)
	return d, m
}
func rpcContext(k core.ObjectKey) context.Context {
	return sctx.WithNamespace(sctx.WithObjectKey(context.Background(), k.ObjectKey), k.Namespace)
}
func TestComponentCloseResultsAndActivities(t *testing.T) {
	for _, mode := range []string{"rpc", "cast", "bypass", "no_route", "not_delegated", "wrapped", "rewritten"} {
		for _, result := range []error{nil, core.ErrRetry, errors.New("business")} {
			t.Run(fmt.Sprintf("%s/%v", mode, result), func(t *testing.T) {
				o := &userObject{}
				opts := []dispatcher.Option{}
				if mode == "bypass" {
					opts = append(opts, dispatcher.WithBypassMethod(func(string) bool { return true }))
				}
				if mode == "not_delegated" {
					opts = append(opts, dispatcher.WithDelegateMethod(func(string) bool { return false }))
				}
				d, m := component(t, func(string, string) (core.ObjectI, error) { return o, nil }, opts...)
				k := key("component")
				w := ready(t, m, k)
				ctx := rpcContext(k)
				if mode == "no_route" {
					ctx = context.Background()
				}
				info := &grpc.UnaryServerInfo{FullMethod: "/test.Service/Call"}
				if mode == "cast" {
					info.FullMethod += server.CastMethodSuffix
				}
				seen := make(chan core.Activity, 1)
				response := &struct{ Value int }{42}
				resp, err := server.ObjectDispatcherUnaryInterceptor(d)(ctx, nil, info, func(context.Context, any) (any, error) {
					seen <- w.mo.Activity()
					mark := core.CloseObject(result)
					if mode == "wrapped" {
						mark = fmt.Errorf("wrap: %w", mark)
					}
					if mode == "rewritten" {
						mark = status.Error(status.Code(mark), mark.Error())
					}
					return response, mark
				})
				switch mode {
				case "cast":
					require.ErrorIs(t, err, core.ErrCast)
				case "rewritten":
					if result == nil {
						require.Equal(t, codes.Unknown, status.Code(err))
					} else {
						require.Error(t, err)
					}
				default:
					require.Equal(t, result, err)
					require.Same(t, response, resp)
				}
				activity := <-seen
				want := core.ActivityRPC
				if mode == "cast" {
					want = core.ActivityCast
				}
				if mode == "bypass" || mode == "not_delegated" || mode == "no_route" {
					want = core.ActivityNone
				}
				require.Equal(t, want, activity.Kind)
				if want != core.ActivityNone {
					require.Equal(t, info.FullMethod, activity.Name)
				}
				if mode == "rewritten" || mode == "not_delegated" || mode == "no_route" {
					require.Zero(t, o.destroyed.Load())
				} else {
					eventually(t, func() bool { return !m.Exist(k) })
					require.EqualValues(t, core.Requested, o.reason.Load())
				}
			})
		}
	}
}
func TestComponentTickAndInitClose(t *testing.T) {
	for _, result := range []error{core.CloseObject(nil), errors.New("tick_error")} {
		o := &userObject{tick: func() error { return result }}
		d, m := component(t, func(string, string) (core.ObjectI, error) { return o, nil })
		_ = d
		k := key("tick")
		ready(t, m, k)
		m.Tick(0, 1)
		if _, closed := core.DecodeCloseObject(result); closed {
			eventually(t, func() bool { return !m.Exist(k) })
			require.EqualValues(t, core.Requested, o.reason.Load())
		} else {
			ready(t, m, k)
			require.Zero(t, o.destroyed.Load())
		}
	}
	for _, result := range []error{nil, core.ErrRetry} {
		_, m := component(t, func(string, string) (core.ObjectI, error) { return nil, core.CloseObject(result) })
		err := failedAttempt(t, m, key("init_close"))
		if result == nil {
			require.Equal(t, codes.FailedPrecondition, status.Code(err))
		} else {
			require.ErrorIs(t, err, result)
		}
	}
}
func TestComponentBypassHaltingRace(t *testing.T) {
	d, m := component(t, func(string, string) (core.ObjectI, error) { return &userObject{}, nil }, dispatcher.WithBypassMethod(func(string) bool { return true }))
	interceptor := server.ObjectDispatcherUnaryInterceptor(d)
	for i := range 100 {
		k := key(fmt.Sprint(i))
		w := ready(t, m, k)
		w.active.Store(false)
		g := newGate(t)
		call := async(func() {
			_, _ = interceptor(rpcContext(k), nil, &grpc.UnaryServerInfo{FullMethod: "/test/Bypass"}, func(context.Context, any) (any, error) { g.block(); return nil, core.CloseObject(nil) })
		})
		// 只等到「bypass 已准入」（访问位在任务开始之前置位），不等 handler 进入门闩：
		// 这样任务开始时的一切读取与 worker 的 BeginDestroy 之间没有先后关系，
		// bypass 路径若读取 halting，-race 一定报告。
		eventually(t, w.active.Load)
		require.True(t, d.Destroy(k.Namespace, k.ObjectKey))
		await(t, g.entered)
		g.open()
		await(t, call)
		eventually(t, func() bool { return !m.Exist(k) })
	}
}

type componentStream struct {
	ctx               context.Context
	cancel            context.CancelFunc
	recvDone          chan struct{}
	halting           func() error
	closeFn           func()
	confirmed, closed atomic.Bool
}

func newComponentStream(k core.ObjectKey) *componentStream {
	ctx, cancel := context.WithCancel(rpcContext(k))
	return &componentStream{ctx: ctx, cancel: cancel, recvDone: make(chan struct{})}
}
func (s *componentStream) Context() context.Context                  { return s.ctx }
func (s *componentStream) RecvDone() <-chan struct{}                 { return s.recvDone }
func (s *componentStream) ConfirmConnected(metadata.MD) error        { s.confirmed.Store(true); return nil }
func (s *componentStream) Send(context.Context, int32, []byte) error { return nil }
func (s *componentStream) Halting() error {
	if s.halting != nil {
		return s.halting()
	}
	return nil
}
func (s *componentStream) Close() {
	s.closed.Store(true)
	s.cancel()
	if s.closeFn != nil {
		s.closeFn()
	}
}

type componentHandler struct {
	handle     func()
	disconnect func()
}

func (h *componentHandler) Handle(context.Context, int32, []byte) {
	if h.handle != nil {
		h.handle()
	}
}
func (h *componentHandler) Disconnect() {
	if h.disconnect != nil {
		h.disconnect()
	}
}
func TestComponentBeginDestroyDoesNotWaitForHaltingSend(t *testing.T) {
	d, m := component(t, func(string, string) (core.ObjectI, error) { return &userObject{}, nil })
	k := key("blocked_send")
	ready(t, m, k)
	send := newGate(t)
	ss := newComponentStream(k)
	ss.halting = func() error { send.block(); return nil }
	ss.closeFn = send.open
	_, err := d.Connect(ss)
	require.NoError(t, err)
	require.True(t, ss.confirmed.Load())
	d.Destroy(k.Namespace, k.ObjectKey)
	await(t, send.entered)
	eventually(t, func() bool { return !m.Exist(k) })
	require.True(t, ss.closed.Load())
}
func TestComponentKillStreamBookkeeping(t *testing.T) {
	for _, stage := range []string{"previous_task", "disconnect", "connect_tail"} {
		t.Run(stage, func(t *testing.T) {
			var o *userObject
			g := newGate(t)
			handler := &componentHandler{}
			if stage == "disconnect" {
				handler.disconnect = g.block
			}
			o = &userObject{connect: func(core.ServerStream) core.ObjectStreamHandler {
				if stage == "connect_tail" {
					g.block()
				}
				return handler
			}}
			d, m := component(t, func(string, string) (core.ObjectI, error) { return o, nil })
			k := key(stage)
			ready(t, m, k)
			ss := newComponentStream(k)
			killed := make(chan struct{})
			killNow := make(chan struct{})
			go func() { <-killNow; m.Kill(k); close(killed) }()
			var callbackDone <-chan struct{}
			if stage == "connect_tail" {
				callbackDone = async(func() { _, _ = d.Connect(ss) })
			} else {
				token, err := d.Connect(ss)
				require.NoError(t, err)
				if stage == "disconnect" {
					callbackDone = async(func() { token.Disconnect(ss) })
				} else {
					require.NoError(t, m.Dispatch(k, func(core.WrapObject, error) { g.block() }))
				}
			}
			// 轮询 mailbox 的执行区间不读取 stream 列表；此前写入的可见性由 worker 协议负责。
			await(t, g.entered)
			close(killNow)
			await(t, killed)
			require.False(t, m.Exist(k))
			g.open()
			if callbackDone != nil {
				await(t, callbackDone)
			}
			require.EqualValues(t, 1, o.destroyed.Load())
			if stage == "connect_tail" {
				require.True(t, ss.closed.Load())
			}
		})
	}
}
func TestComponentOldStreamCannotReachNewInstance(t *testing.T) {
	var handled atomic.Int64
	handler := &componentHandler{handle: func() { handled.Add(1) }, disconnect: func() { handled.Add(1) }}
	d, m := component(t, func(string, string) (core.ObjectI, error) {
		return &userObject{connect: func(core.ServerStream) core.ObjectStreamHandler { return handler }}, nil
	})
	k := key("generation")
	ss := newComponentStream(k)
	token, err := d.Connect(ss)
	require.NoError(t, err)
	m.Kill(k)
	eventually(t, func() bool { return !m.Exist(k) })
	ready(t, m, k)
	token.Handle(context.Background(), 1, nil)
	token.Disconnect(ss)
	ready(t, m, k)
	require.Zero(t, handled.Load())
}
func TestComponentCastRejectedInHalting(t *testing.T) {
	d, m := component(t, func(string, string) (core.ObjectI, error) { return &userObject{}, nil })
	k := key("cast_halting")
	ss := newComponentStream(k)
	_, err := d.Connect(ss)
	require.NoError(t, err)
	w, _ := m.workers.Get(keyOf(k))
	d.Destroy(k.Namespace, k.ObjectKey)
	eventually(t, func() bool { return stateIs(w, halting) })
	_, err = server.ObjectDispatcherUnaryInterceptor(d)(rpcContext(k), nil, &grpc.UnaryServerInfo{FullMethod: "/test/Do" + server.CastMethodSuffix}, func(context.Context, any) (any, error) { t.Error("cast must not run"); return nil, nil })
	require.ErrorIs(t, err, core.ErrHalting)
	close(ss.recvDone)
}

// Keep the fixture's stream metadata concurrency explicit, including reentrant Close.
func TestComponentDestroyReentrantClose(t *testing.T) {
	_, m := component(t, func(string, string) (core.ObjectI, error) { return &userObject{}, nil })
	k := key("reentrant")
	w := ready(t, m, k)
	mo := w.mo.(*dispatcher.ManagedObject)
	ss := newComponentStream(k)
	var once sync.Once
	ss.closeFn = func() { once.Do(func() { mo.UnregisterStream(ss) }) }
	require.NoError(t, m.Dispatch(k, func(core.WrapObject, error) { mo.RegisterStream(ss) }))
	ready(t, m, k)
	m.Kill(k)
	eventually(t, func() bool { return !m.Exist(k) })
	mo.RegisterStream(ss)
}

//go:noinline
func p4bFrozenTask(release <-chan struct{}) { <-release }

func TestP4bKillCallerHasNoTaskSynchronization(t *testing.T) {
	initGate := newGate(t)
	d, m := component(t, func(string, string) (core.ObjectI, error) { initGate.block(); return &userObject{}, nil })
	_ = d
	t.Cleanup(initGate.open)
	k := key("p4b")
	ss := newComponentStream(k)
	release := make(chan struct{})
	taskReturned := make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	require.NoError(t, m.Dispatch(k, func(obj core.WrapObject, e error) {
		if e == nil {
			obj.(*dispatcher.ManagedObject).RegisterStream(ss)
		}
	}))
	require.NoError(t, m.Dispatch(k, func(_ core.WrapObject, e error) {
		if e == nil {
			p4bFrozenTask(release)
			close(taskReturned)
		}
	}))
	killed := make(chan error, 1)
	// 在前一个任务写元数据之前就启动；之后只看运行时栈，不接收任务/测试线程的完成信号。
	// 两个任务也在 Init 放行前入队，避免后续入队的桶锁给旧实现补上一条偶然的同步边。
	go func() {
		timeout := time.NewTimer(5 * time.Second)
		defer timeout.Stop()
		for {
			stack := make([]byte, 1024*1024)
			n := runtime.Stack(stack, true)
			if bytes.Contains(stack[:n], []byte("worker3.p4bFrozenTask(")) {
				m.Kill(k)
				killed <- nil
				return
			}
			select {
			case <-timeout.C:
				killed <- errors.New("frozen task not observed")
				return
			default:
				runtime.Gosched()
			}
		}
	}()
	initGate.open()
	require.NoError(t, <-killed)
	require.False(t, m.Exist(k))
	require.True(t, ss.closed.Load())
	once.Do(func() { close(release) })
	await(t, taskReturned)
}
