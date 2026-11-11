package server

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sctx "github.com/legamerdc/hive/context"
	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/dispatcher"
	"github.com/legamerdc/hive/provider"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ========== Mock Objects ==========

type mockObject struct {
	ns        string
	objectKey string
}

func (m *mockObject) Destroy(ns, objectKey string, reason core.CloseReason) error {
	return nil
}

func (m *mockObject) Tick(tickCount int64, nowMilli int64) error { return nil }

func (m *mockObject) OnConnect(ss core.ServerStream) core.ObjectStreamHandler {
	return nil
}

var _ core.ObjectI = (*mockObject)(nil)

type mockObjectInit struct {
	initErr error
}

func (m *mockObjectInit) InitObject(ns, objectKey string) (core.ObjectI, error) {
	if m.initErr != nil {
		return nil, m.initErr
	}
	return &mockObject{ns: ns, objectKey: objectKey}, nil
}

var _ core.ObjectInitI = (*mockObjectInit)(nil)

// mockWorkerManager implements provider.WorkerManagerI for testing
type mockWorkerManager struct {
	mu           sync.RWMutex
	objects      map[string]core.ManagedObjectI
	factory      core.ManagedObjectFactory
	dispatchErr  error
	executeErr   error
	blocking     bool      // if true, Dispatch won't call the task
	dispatchCh   chan bool // signals when dispatch is called
	stopCh       chan struct{}
	stopped      atomic.Bool
	dispatchSync bool // if true, dispatch synchronously
}

func newMockWorkerManager(factory core.ManagedObjectFactory) *mockWorkerManager {
	return &mockWorkerManager{
		objects:    make(map[string]core.ManagedObjectI),
		factory:    factory,
		dispatchCh: make(chan bool, 100),
		stopCh:     make(chan struct{}),
	}
}

func (m *mockWorkerManager) Dispatch(key core.ObjectKey, task core.Task) error {
	if m.dispatchErr != nil {
		return m.dispatchErr
	}

	m.mu.Lock()
	workerKey := key.WorkerKey()
	obj, exists := m.objects[workerKey]
	if !exists && m.factory != nil {
		mo := m.factory.NewManagedObject(key)
		if err := mo.Init(); err != nil {
			m.mu.Unlock()
			task(nil, err)
			return nil
		}
		m.objects[workerKey] = mo
		obj = mo
	}
	m.mu.Unlock()

	if m.blocking {
		select {
		case m.dispatchCh <- true:
		default:
		}
		return nil
	}

	if m.dispatchSync {
		if obj != nil {
			task(obj, nil)
		} else {
			task(nil, core.ErrObjectNotExist)
		}
	} else {
		go func() {
			if obj != nil {
				task(obj, nil)
			} else {
				task(nil, core.ErrObjectNotExist)
			}
		}()
	}
	return nil
}

func (m *mockWorkerManager) TryDispatch(key core.ObjectKey, task core.Task) error {
	m.mu.RLock()
	obj, exists := m.objects[key.WorkerKey()]
	m.mu.RUnlock()

	if !exists {
		return core.ErrObjectNotExist
	}

	task(obj, nil)
	return nil
}

func (m *mockWorkerManager) TryExecute(key core.ObjectKey, task core.Task) error {
	if m.executeErr != nil {
		return m.executeErr
	}

	m.mu.RLock()
	obj, exists := m.objects[key.WorkerKey()]
	m.mu.RUnlock()

	if !exists {
		return core.ErrObjectNotExist
	}

	task(obj, nil)
	return nil
}

func (m *mockWorkerManager) Tick(shard int, round int64) {}

func (m *mockWorkerManager) Kick(keys []string, reason core.CloseReason) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, key := range keys {
		delete(m.objects, key)
	}
}

func (m *mockWorkerManager) Kill(key core.ObjectKey) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.objects, key.WorkerKey())
}

func (m *mockWorkerManager) CheckAndKickObjects(isMe func(key core.ObjectKey) bool) {}

func (m *mockWorkerManager) Stop() {
	if m.stopped.CompareAndSwap(false, true) {
		close(m.stopCh)
	}
}

func (m *mockWorkerManager) WaitStop() {
	<-m.stopCh
}

func (m *mockWorkerManager) Exist(key core.ObjectKey) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	_, exists := m.objects[key.WorkerKey()]
	return exists
}

func (m *mockWorkerManager) Shards() int { return 16 }

func (m *mockWorkerManager) Count() int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return int64(len(m.objects))
}

func (m *mockWorkerManager) IterateShard(shard int, fn func(key core.ObjectKey, dispatch func(core.Task) error) bool) {
}

func (m *mockWorkerManager) addObject(key core.ObjectKey, obj core.ManagedObjectI) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.objects[key.WorkerKey()] = obj
}

var _ provider.WorkerManagerI = (*mockWorkerManager)(nil)

// ========== Helper Functions ==========

func createTestDispatcher(t *testing.T, opts ...dispatcher.Option) (*dispatcher.Dispatcher, *mockWorkerManager) {
	var wm *mockWorkerManager
	wmCreator := func(factory core.ManagedObjectFactory) provider.WorkerManagerI {
		wm = newMockWorkerManager(factory)
		wm.dispatchSync = true // synchronous dispatch for easier testing
		return wm
	}

	baseOpts := []dispatcher.Option{
		dispatcher.WithWorkerManagerCreator(wmCreator),
		dispatcher.WithObjectInit(&mockObjectInit{}),
	}
	baseOpts = append(baseOpts, opts...)

	d, err := dispatcher.NewDispatcher(context.Background(), baseOpts...)
	require.NoError(t, err)
	t.Cleanup(func() { d.Close() })

	return d, wm
}

// ========== Tests ==========

func TestObjectDispatcherUnaryInterceptor_PanicRecovery(t *testing.T) {
	d, _ := createTestDispatcher(t)

	interceptor := ObjectDispatcherUnaryInterceptor(d)

	// Handler that panics
	handler := func(ctx context.Context, req any) (any, error) {
		panic("test panic")
	}

	ctx := sctx.WithObjectKey(context.Background(), "test-key")
	info := &grpc.UnaryServerInfo{FullMethod: "/test.Service/Method"}

	resp, err := interceptor(ctx, "request", info, handler)

	assert.Nil(t, resp)
	assert.Equal(t, core.ErrServerPanic, err)
}

func TestObjectDispatcherUnaryInterceptor_ShouldDelegateReturnsFalse(t *testing.T) {
	delegateMethod := func(method string) bool {
		return method == "/delegated/Method"
	}

	d, _ := createTestDispatcher(t, dispatcher.WithDelegateMethod(delegateMethod))

	interceptor := ObjectDispatcherUnaryInterceptor(d)

	called := false
	handler := func(ctx context.Context, req any) (any, error) {
		called = true
		return "response", nil
	}

	ctx := sctx.WithObjectKey(context.Background(), "test-key")
	info := &grpc.UnaryServerInfo{FullMethod: "/not.delegated/Method"}

	resp, err := interceptor(ctx, "request", info, handler)

	assert.True(t, called, "handler should be called directly")
	assert.Equal(t, "response", resp)
	assert.NoError(t, err)
}

func TestObjectDispatcherUnaryInterceptor_EmptyRouteKey(t *testing.T) {
	d, _ := createTestDispatcher(t)

	interceptor := ObjectDispatcherUnaryInterceptor(d)

	called := false
	handler := func(ctx context.Context, req any) (any, error) {
		called = true
		return "response", nil
	}

	// Context without routeKey
	ctx := context.Background()
	info := &grpc.UnaryServerInfo{FullMethod: "/test.Service/Method"}

	resp, err := interceptor(ctx, "request", info, handler)

	assert.True(t, called, "handler should be called directly when routeKey is empty")
	assert.Equal(t, "response", resp)
	assert.NoError(t, err)
}

func TestObjectDispatcherUnaryInterceptor_CastMethod(t *testing.T) {
	d, wm := createTestDispatcher(t)

	interceptor := ObjectDispatcherUnaryInterceptor(d)

	handlerCalled := atomic.Bool{}
	handler := func(ctx context.Context, req any) (any, error) {
		handlerCalled.Store(true)
		return "response", nil
	}

	ctx := sctx.WithObjectKey(context.Background(), "test-key")
	// Method name contains CastMethodSuffix
	info := &grpc.UnaryServerInfo{FullMethod: "/test.Service/SendGrpcCastMsg"}

	// Make dispatch async to verify cast returns immediately
	wm.dispatchSync = false

	resp, err := interceptor(ctx, "request", info, handler)

	// Cast should return immediately without waiting
	assert.Nil(t, resp)
	assert.Equal(t, core.ErrCast, err)

	// Wait a bit for async handler to be called
	time.Sleep(50 * time.Millisecond)
	assert.True(t, handlerCalled.Load(), "handler should be called for cast method")
}

func TestObjectDispatcherUnaryInterceptor_CastDispatchError(t *testing.T) {
	for _, dispatchErr := range []error{core.ErrObjectBusy, core.ErrClosing} {
		t.Run(dispatchErr.Error(), func(t *testing.T) {
			d, wm := createTestDispatcher(t)
			wm.dispatchErr = dispatchErr
			var handlerCalled atomic.Bool
			handler := func(context.Context, any) (any, error) {
				handlerCalled.Store(true)
				return nil, nil
			}
			ctx := sctx.WithObjectKey(context.Background(), "test-key")
			info := &grpc.UnaryServerInfo{FullMethod: "/test.Service/SendGrpcCastMsg"}

			resp, err := ObjectDispatcherUnaryInterceptor(d)(ctx, "request", info, handler)

			assert.Nil(t, resp)
			assert.ErrorIs(t, err, dispatchErr)
			assert.False(t, handlerCalled.Load(), "rejected cast must not execute")
		})
	}
}

func TestObjectDispatcherUnaryInterceptor_DefaultTimeout(t *testing.T) {
	d, wm := createTestDispatcher(t)

	interceptor := ObjectDispatcherUnaryInterceptor(d)

	var capturedCtx context.Context
	handler := func(ctx context.Context, req any) (any, error) {
		capturedCtx = ctx
		return "response", nil
	}

	// Context without deadline
	ctx := sctx.WithObjectKey(context.Background(), "test-key")
	wm.dispatchSync = true

	info := &grpc.UnaryServerInfo{FullMethod: "/test.Service/Method"}

	_, _ = interceptor(ctx, "request", info, handler)

	// The context passed to handler should have a deadline
	deadline, ok := capturedCtx.Deadline()
	assert.True(t, ok, "context should have deadline set")
	assert.True(t, deadline.After(time.Now()), "deadline should be in the future")
}

func TestObjectDispatcherUnaryInterceptor_NormalDispatch(t *testing.T) {
	d, wm := createTestDispatcher(t)

	interceptor := ObjectDispatcherUnaryInterceptor(d)

	handler := func(ctx context.Context, req any) (any, error) {
		obj := sctx.GetObject(ctx)
		assert.NotNil(t, obj, "object should be attached to context")
		return "response", nil
	}

	ctx := sctx.WithObjectKey(context.Background(), "test-key")
	wm.dispatchSync = true

	info := &grpc.UnaryServerInfo{FullMethod: "/test.Service/Method"}

	resp, err := interceptor(ctx, "request", info, handler)

	assert.Equal(t, "response", resp)
	assert.NoError(t, err)
}

func TestObjectDispatcherUnaryInterceptor_BypassSuccess(t *testing.T) {
	bypassMethod := func(method string) bool {
		return method == "/test.Service/BypassMethod"
	}

	// Use stateless mode for simpler bypass testing
	d, wm := createTestDispatcher(t, dispatcher.WithBypassMethod(bypassMethod))

	// Pre-create an object for bypass to find
	key := core.ObjectKey{Namespace: "", RouteKey: "test-key", ObjectKey: "test-key"}
	mo := dispatcher.NewManagedObject(key, d)
	require.NoError(t, mo.Init())
	wm.addObject(key, mo)

	interceptor := ObjectDispatcherUnaryInterceptor(d)

	handler := func(ctx context.Context, req any) (any, error) {
		return "bypass-response", nil
	}

	ctx := sctx.WithObjectKey(context.Background(), "test-key")
	info := &grpc.UnaryServerInfo{FullMethod: "/test.Service/BypassMethod"}

	resp, err := interceptor(ctx, "request", info, handler)

	assert.Equal(t, "bypass-response", resp)
	assert.NoError(t, err)
}

// Regression for N4: a bypass handler that runs and returns a *business* error
// must NOT be re-executed via normal dispatch. The handler must run exactly once
// and its business error must surface to the caller unchanged.
func TestObjectDispatcherUnaryInterceptor_BypassBusinessErrorNotReExecuted(t *testing.T) {
	bypassMethod := func(method string) bool {
		return method == "/test.Service/BypassMethod"
	}

	d, wm := createTestDispatcher(t, dispatcher.WithBypassMethod(bypassMethod))

	// Pre-create an object so the bypass path can execute the handler.
	key := core.ObjectKey{Namespace: "", RouteKey: "test-key", ObjectKey: "test-key"}
	mo := dispatcher.NewManagedObject(key, d)
	require.NoError(t, mo.Init())
	wm.addObject(key, mo)

	var calls atomic.Int32
	businessErr := status.Error(codes.NotFound, "no profile")
	handler := func(ctx context.Context, req any) (any, error) {
		calls.Add(1)
		return nil, businessErr
	}

	ctx := sctx.WithObjectKey(context.Background(), "test-key")
	info := &grpc.UnaryServerInfo{FullMethod: "/test.Service/BypassMethod"}

	interceptor := ObjectDispatcherUnaryInterceptor(d)
	resp, err := interceptor(ctx, "request", info, handler)

	assert.Nil(t, resp)
	assert.Equal(t, businessErr, err, "business error must surface unchanged, not be swallowed by fallthrough")
	assert.Equal(t, int32(1), calls.Load(), "handler must execute exactly once (no re-dispatch)")
}

func TestObjectDispatcherUnaryInterceptor_BypassFallback(t *testing.T) {
	bypassMethod := func(method string) bool {
		return method == "/test.Service/BypassMethod"
	}

	d, wm := createTestDispatcher(t, dispatcher.WithBypassMethod(bypassMethod))
	wm.executeErr = core.ErrObjectNotExist

	interceptor := ObjectDispatcherUnaryInterceptor(d)

	handler := func(ctx context.Context, req any) (any, error) {
		return "dispatch-response", nil
	}

	ctx := sctx.WithObjectKey(context.Background(), "test-key")
	info := &grpc.UnaryServerInfo{FullMethod: "/test.Service/BypassMethod"}

	resp, err := interceptor(ctx, "request", info, handler)

	// Should fall back to normal dispatch
	assert.Equal(t, "dispatch-response", resp)
	assert.NoError(t, err)
}

func TestObjectDispatcherUnaryInterceptor_HaltingCheck(t *testing.T) {
	// Use stateless mode to avoid routing checks
	d, wm := createTestDispatcher(t)

	// Create a halting object
	key := core.ObjectKey{Namespace: "", RouteKey: "halting-key", ObjectKey: "halting-key"}
	mo := dispatcher.NewManagedObject(key, d)
	require.NoError(t, mo.Init())

	// Begin destroy to set halting flag
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	<-mo.BeginDestroy(ctx)

	wm.addObject(key, mo)

	interceptor := ObjectDispatcherUnaryInterceptor(d)

	handler := func(ctx context.Context, req any) (any, error) {
		t.Fatal("handler should not be called for halting object")
		return nil, nil
	}

	reqCtx := sctx.WithObjectKey(context.Background(), "halting-key")
	info := &grpc.UnaryServerInfo{FullMethod: "/test.Service/Method"}

	_, err := interceptor(reqCtx, "request", info, handler)

	assert.Equal(t, core.ErrHalting, err)
}

func TestObjectDispatcherUnaryInterceptor_ContextTimeout(t *testing.T) {
	d, wm := createTestDispatcher(t)

	// Make dispatch blocking to simulate slow processing
	wm.blocking = true

	interceptor := ObjectDispatcherUnaryInterceptor(d)

	handler := func(ctx context.Context, req any) (any, error) {
		return "response", nil
	}

	// Create context with very short timeout
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	ctx = sctx.WithObjectKey(ctx, "test-key")

	info := &grpc.UnaryServerInfo{FullMethod: "/test.Service/Method"}

	_, err := interceptor(ctx, "request", info, handler)

	assert.Equal(t, core.ErrRPCCallTimeout, err)
}

func TestObjectDispatcherUnaryInterceptor_DispatchError(t *testing.T) {
	d, wm := createTestDispatcher(t)
	wm.dispatchErr = errors.New("dispatch failed")

	interceptor := ObjectDispatcherUnaryInterceptor(d)

	handler := func(ctx context.Context, req any) (any, error) {
		return "response", nil
	}

	ctx := sctx.WithObjectKey(context.Background(), "test-key")
	info := &grpc.UnaryServerInfo{FullMethod: "/test.Service/Method"}

	_, err := interceptor(ctx, "request", info, handler)

	assert.Error(t, err)
	assert.Equal(t, "dispatch failed", err.Error())
}

func TestObjectDispatcherUnaryInterceptor_HandlerError(t *testing.T) {
	d, wm := createTestDispatcher(t)
	wm.dispatchSync = true

	interceptor := ObjectDispatcherUnaryInterceptor(d)

	expectedErr := errors.New("handler error")
	handler := func(ctx context.Context, req any) (any, error) {
		return nil, expectedErr
	}

	ctx := sctx.WithObjectKey(context.Background(), "test-key")
	info := &grpc.UnaryServerInfo{FullMethod: "/test.Service/Method"}

	_, err := interceptor(ctx, "request", info, handler)

	assert.Equal(t, expectedErr, err)
}

func TestWrapTaskWithHaltingCheck(t *testing.T) {
	t.Run("passes through existing error", func(t *testing.T) {
		existingErr := errors.New("existing error")
		var capturedErr error

		task := dispatcher.WrapTaskWithHaltingCheck(func(obj core.WrapObject, err error) {
			capturedErr = err
		})

		task(nil, existingErr)

		assert.Equal(t, existingErr, capturedErr)
	})

	t.Run("returns ErrHalting for halting object", func(t *testing.T) {
		// Use stateless mode to avoid routing checks
		d, _ := createTestDispatcher(t)

		key := core.ObjectKey{Namespace: "", RouteKey: "test", ObjectKey: "test"}
		mo := dispatcher.NewManagedObject(key, d)
		require.NoError(t, mo.Init())

		// Begin destroy to set halting flag
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		<-mo.BeginDestroy(ctx)

		var capturedErr error
		task := dispatcher.WrapTaskWithHaltingCheck(func(obj core.WrapObject, err error) {
			capturedErr = err
		})

		task(mo, nil)

		assert.Equal(t, core.ErrHalting, capturedErr)
	})

	t.Run("executes normally for non-halting object", func(t *testing.T) {
		// Use stateless mode to avoid routing checks
		d, _ := createTestDispatcher(t)

		key := core.ObjectKey{Namespace: "", RouteKey: "test", ObjectKey: "test"}
		mo := dispatcher.NewManagedObject(key, d)
		require.NoError(t, mo.Init())

		executed := false
		task := dispatcher.WrapTaskWithHaltingCheck(func(obj core.WrapObject, err error) {
			executed = true
			assert.Nil(t, err)
		})

		task(mo, nil)

		assert.True(t, executed)
	})
}

func TestDispatchRequestCast_FireAndForget(t *testing.T) {
	d, wm := createTestDispatcher(t)

	handlerCalled := atomic.Bool{}
	handler := func(ctx context.Context, req any) (any, error) {
		handlerCalled.Store(true)
		return "response", nil
	}

	key := core.ObjectKey{Namespace: "", RouteKey: "cast-key", ObjectKey: "cast-key"}

	// Make dispatch async
	wm.dispatchSync = false

	err := dispatchRequestCast(d, key, "request", handler, nil)

	assert.NoError(t, err)

	// Wait for async handler
	time.Sleep(50 * time.Millisecond)
	assert.True(t, handlerCalled.Load())
}

func TestExtractMetadataUnaryInterceptor(t *testing.T) {
	interceptor := ExtractMetadataUnaryInterceptor()

	var capturedCtx context.Context
	handler := func(ctx context.Context, req any) (any, error) {
		capturedCtx = ctx
		return "response", nil
	}

	ctx := context.Background()
	info := &grpc.UnaryServerInfo{FullMethod: "/test.Service/Method"}

	resp, err := interceptor(ctx, "request", info, handler)

	assert.Equal(t, "response", resp)
	assert.NoError(t, err)
	assert.NotNil(t, capturedCtx)
}
