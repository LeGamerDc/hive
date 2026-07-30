package streammgr

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sctx "github.com/legamerdc/hive/context"
	"github.com/legamerdc/hive/core"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
)

// --- Mock types ---

type mockClientStream struct {
	mu       sync.Mutex
	sendFunc func(ctx context.Context, api int32, data []byte) error
	recvFunc func() (context.Context, int32, []byte, error)
	header   metadata.MD
	closeCh  chan struct{} // closed on Close(), recv goroutines can select on this
	closed   bool
}

func newMockClientStream() *mockClientStream {
	return &mockClientStream{closeCh: make(chan struct{})}
}

func (m *mockClientStream) Send(ctx context.Context, api int32, data []byte) error {
	if m.sendFunc != nil {
		return m.sendFunc(ctx, api, data)
	}
	return nil
}

func (m *mockClientStream) Recv() (context.Context, int32, []byte, error) {
	if m.recvFunc != nil {
		return m.recvFunc()
	}
	select {} // block forever
}

func (m *mockClientStream) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.closed {
		m.closed = true
		close(m.closeCh)
	}
	return nil
}

func (m *mockClientStream) Header() (metadata.MD, error) {
	if m.header != nil {
		return m.header, nil
	}
	return metadata.MD{}, nil
}

type mockConnector struct {
	mu          sync.Mutex
	connectFunc func(ctx context.Context) (core.ClientStream, error)
	calls       int
}

func (m *mockConnector) Connect(ctx context.Context) (core.ClientStream, error) {
	m.mu.Lock()
	m.calls++
	fn := m.connectFunc
	m.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return &mockClientStream{}, nil
}

func (m *mockConnector) GetCalls() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls
}

// --- Test ClientHandler ---

type testClientHandler struct {
	onRecv       func(ctx context.Context, api int32, data []byte)
	onDisconnect func()
}

func (h *testClientHandler) OnRecv(ctx context.Context, api int32, data []byte) {
	if h.onRecv != nil {
		h.onRecv(ctx, api, data)
	}
}

func (h *testClientHandler) OnDisconnect() {
	if h.onDisconnect != nil {
		h.onDisconnect()
	}
}

// --- Helper to create a test manager ---

func newTestManager(connector Connector, extraOpts ...Option) *Manager {
	opts := []Option{
		WithMaxIdleTime(5 * time.Minute),
		WithEvictInterval(time.Hour), // don't auto-evict during tests
		WithReconnectBackoff(10*time.Millisecond, 50*time.Millisecond),
	}
	opts = append(opts, extraOpts...)
	return NewManager(connector, opts...)
}

// waitForSend waits until a message is delivered via ClientStream.Send.
func waitForSend(t *testing.T, ch <-chan struct{}, timeout time.Duration) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(timeout):
		t.Fatal("timeout waiting for send delivery")
	}
}

// --- ManagedStream Tests ---

func TestManagedStream_ConnectAndDrain(t *testing.T) {
	sentItems := make(chan int32, 10)

	conn := &mockConnector{
		connectFunc: func(ctx context.Context) (core.ClientStream, error) {
			return &mockClientStream{
				sendFunc: func(ctx context.Context, api int32, data []byte) error {
					sentItems <- api
					return nil
				},
				recvFunc: func() (context.Context, int32, []byte, error) {
					<-ctx.Done()
					return nil, 0, nil, ctx.Err()
				},
			}, nil
		},
	}

	mgr := newTestManager(conn)
	defer mgr.Stop()

	// Enqueue 3 messages before connection is established
	for i := int32(1); i <= 3; i++ {
		err := mgr.Send(context.Background(), testNs, "test-obj", i, nil)
		require.NoError(t, err)
	}

	// Wait for all 3 messages to be delivered in FIFO order
	for i := int32(1); i <= 3; i++ {
		select {
		case api := <-sentItems:
			assert.Equal(t, i, api, "messages should be delivered in FIFO order")
		case <-time.After(2 * time.Second):
			t.Fatalf("timeout waiting for message %d", i)
		}
	}
}

func TestManagedStream_ConnectFail_Backoff(t *testing.T) {
	var attempts atomic.Int32
	succeedAfter := 3

	conn := &mockConnector{
		connectFunc: func(ctx context.Context) (core.ClientStream, error) {
			n := int(attempts.Add(1))
			if n < succeedAfter {
				return nil, errors.New("connect failed")
			}
			return &mockClientStream{
				recvFunc: func() (context.Context, int32, []byte, error) {
					<-ctx.Done()
					return nil, 0, nil, ctx.Err()
				},
			}, nil
		},
	}

	mgr := newTestManager(conn)
	defer mgr.Stop()

	// Trigger stream creation
	_ = mgr.Send(context.Background(), testNs, "test-obj", 1, nil)

	require.Eventually(t, func() bool {
		return int(attempts.Load()) >= succeedAfter
	}, 2*time.Second, 10*time.Millisecond, "should retry connect")
}

func TestManagedStream_ConnectErrorHandler(t *testing.T) {
	var errCount atomic.Int32

	conn := &mockConnector{
		connectFunc: func(ctx context.Context) (core.ClientStream, error) {
			if errCount.Load() < 2 {
				errCount.Add(1)
				return nil, errors.New("connect failed")
			}
			return &mockClientStream{
				recvFunc: func() (context.Context, int32, []byte, error) {
					<-ctx.Done()
					return nil, 0, nil, ctx.Err()
				},
			}, nil
		},
	}

	var handlerCalls atomic.Int32
	mgr := newTestManager(conn,
		WithConnectErrorHandler(func(ns, objectKey string, err error) {
			handlerCalls.Add(1)
			assert.Equal(t, testNs, ns)
			assert.Equal(t, "test-obj", objectKey)
			assert.Error(t, err)
		}),
	)
	defer mgr.Stop()

	_ = mgr.Send(context.Background(), testNs, "test-obj", 1, nil)

	require.Eventually(t, func() bool {
		return handlerCalls.Load() >= 2
	}, 2*time.Second, 10*time.Millisecond, "error handler should be called")
}

func TestManagedStream_RecvHandler(t *testing.T) {
	recvCh := make(chan struct{}, 10)
	var recvCount atomic.Int32

	conn := &mockConnector{
		connectFunc: func(ctx context.Context) (core.ClientStream, error) {
			callCount := 0
			return &mockClientStream{
				recvFunc: func() (context.Context, int32, []byte, error) {
					callCount++
					if callCount <= 3 {
						return context.Background(), int32(callCount), []byte("data"), nil //nolint:gosec // 测试计数器，无溢出风险
					}
					<-ctx.Done()
					return nil, 0, nil, ctx.Err()
				},
			}, nil
		},
	}

	mgr := newTestManager(conn,
		WithOnConnect(func(ns, objectKey string, header metadata.MD, send func(context.Context, int32, []byte) error) (ClientHandler, error) {
			assert.Equal(t, testNs, ns)
			assert.Equal(t, "test-obj", objectKey)
			return &testClientHandler{
				onRecv: func(ctx context.Context, api int32, data []byte) {
					recvCount.Add(1)
					assert.Equal(t, []byte("data"), data)
					recvCh <- struct{}{}
				},
			}, nil
		}),
	)
	defer mgr.Stop()

	_ = mgr.Send(context.Background(), testNs, "test-obj", 1, nil)

	for i := range 3 {
		select {
		case <-recvCh:
		case <-time.After(2 * time.Second):
			t.Fatalf("timeout waiting for recv %d", i+1)
		}
	}

	assert.Equal(t, int32(3), recvCount.Load())
}

func TestManagedStream_Reconnect_PendingSurvives(t *testing.T) {
	var connectCount atomic.Int32
	delivered := make(chan int32, 10)

	conn := &mockConnector{
		connectFunc: func(ctx context.Context) (core.ClientStream, error) {
			n := connectCount.Add(1)
			return &mockClientStream{
				sendFunc: func(ctx context.Context, api int32, data []byte) error {
					if n == 1 {
						return errors.New("send failed")
					}
					delivered <- api
					return nil
				},
				recvFunc: func() (context.Context, int32, []byte, error) {
					if n == 1 {
						// First connection: break quickly to trigger reconnect
						time.Sleep(20 * time.Millisecond)
						return nil, 0, nil, errors.New("stream broken")
					}
					<-ctx.Done()
					return nil, 0, nil, ctx.Err()
				},
			}, nil
		},
	}

	mgr := newTestManager(conn)
	defer mgr.Stop()

	err := mgr.Send(context.Background(), testNs, "test-obj", 42, []byte("important"))
	require.NoError(t, err)

	// The message should be delivered after reconnect (via pending)
	select {
	case api := <-delivered:
		assert.Equal(t, int32(42), api)
	case <-time.After(3 * time.Second):
		t.Fatal("pending message should survive reconnect")
	}

	assert.GreaterOrEqual(t, connectCount.Load(), int32(2))
}

func TestManagedStream_Halting_Pending(t *testing.T) {
	var connectCount atomic.Int32
	delivered := make(chan int32, 10)

	conn := &mockConnector{
		connectFunc: func(ctx context.Context) (core.ClientStream, error) {
			n := connectCount.Add(1)
			return &mockClientStream{
				sendFunc: func(ctx context.Context, api int32, data []byte) error {
					if n == 1 {
						return core.ErrHalting
					}
					delivered <- api
					return nil
				},
				recvFunc: func() (context.Context, int32, []byte, error) {
					if n == 1 {
						time.Sleep(10 * time.Millisecond)
						return nil, 0, nil, io.EOF
					}
					<-ctx.Done()
					return nil, 0, nil, ctx.Err()
				},
			}, nil
		},
	}

	mgr := newTestManager(conn)
	defer mgr.Stop()

	err := mgr.Send(context.Background(), testNs, "test-obj", 42, []byte("important"))
	require.NoError(t, err)

	select {
	case api := <-delivered:
		assert.Equal(t, int32(42), api)
	case <-time.After(3 * time.Second):
		t.Fatal("pending message should survive Halting and be delivered after reconnect")
	}

	assert.GreaterOrEqual(t, connectCount.Load(), int32(2))
}

func TestManagedStream_PendingMsgExpired(t *testing.T) {
	var connectCount atomic.Int32
	sendErrCh := make(chan error, 10)
	delivered := make(chan int32, 10)

	firstSendFailed := make(chan struct{})

	conn := &mockConnector{
		connectFunc: func(ctx context.Context) (core.ClientStream, error) {
			n := connectCount.Add(1)
			if n == 2 {
				// Delay reconnect long enough for the per-second deadline to expire.
				time.Sleep(1100 * time.Millisecond)
			}
			return &mockClientStream{
				sendFunc: func(ctx context.Context, api int32, data []byte) error {
					if n == 1 {
						close(firstSendFailed)
						return errors.New("send failed")
					}
					delivered <- api
					return nil
				},
				recvFunc: func() (context.Context, int32, []byte, error) {
					if n == 1 {
						time.Sleep(5 * time.Millisecond)
						return nil, 0, nil, errors.New("stream broken")
					}
					<-ctx.Done()
					return nil, 0, nil, ctx.Err()
				},
			}, nil
		},
	}

	mgr := newTestManager(conn,
		WithSendErrorHandler(func(ns, objectKey string, ctx context.Context, api int32, data []byte, err error) {
			sendErrCh <- err
		}),
	)
	defer mgr.Stop()

	// Deadline = current second. Not expired at first dequeue (same second),
	// but expires by the time the 1.1s reconnect delay completes.
	shortTTLCtx := sctx.WithStreamDeadline(context.Background(), time.Now().Unix())
	err := mgr.Send(shortTTLCtx, testNs, "test-obj", 1, nil)
	require.NoError(t, err)

	<-firstSendFailed

	err = mgr.Send(context.Background(), testNs, "test-obj", 2, nil)
	require.NoError(t, err)

	select {
	case err := <-sendErrCh:
		assert.ErrorIs(t, err, ErrMessageExpired)
	case <-time.After(3 * time.Second):
		t.Fatal("SendErrorHandler should be called for expired pending message")
	}

	select {
	case api := <-delivered:
		assert.Equal(t, int32(2), api)
	case <-time.After(3 * time.Second):
		t.Fatal("subsequent messages should still be delivered after pending message expires")
	}
}

func TestManagedStream_MsgExpired(t *testing.T) {
	sendErrCh := make(chan error, 10)

	conn := &mockConnector{
		connectFunc: func(ctx context.Context) (core.ClientStream, error) {
			return &mockClientStream{
				sendFunc: func(ctx context.Context, api int32, data []byte) error {
					return nil
				},
				recvFunc: func() (context.Context, int32, []byte, error) {
					<-ctx.Done()
					return nil, 0, nil, ctx.Err()
				},
			}, nil
		},
	}

	mgr := newTestManager(conn,
		WithSendErrorHandler(func(ns, objectKey string, ctx context.Context, api int32, data []byte, err error) {
			sendErrCh <- err
		}),
	)
	defer mgr.Stop()

	// Send a message with an already-expired deadline.
	expiredCtx := sctx.WithStreamDeadline(context.Background(), time.Now().Add(-time.Second).Unix())
	err := mgr.Send(expiredCtx, testNs, "test-obj", 1, nil)
	require.NoError(t, err) // enqueue succeeds even if deadline has passed

	select {
	case err := <-sendErrCh:
		assert.ErrorIs(t, err, ErrMessageExpired)
	case <-time.After(2 * time.Second):
		t.Fatal("SendErrorHandler should be called for expired message")
	}
}

func TestManagedStream_Close(t *testing.T) {
	conn := &mockConnector{
		connectFunc: func(ctx context.Context) (core.ClientStream, error) {
			return &mockClientStream{
				recvFunc: func() (context.Context, int32, []byte, error) {
					<-ctx.Done()
					return nil, 0, nil, ctx.Err()
				},
			}, nil
		},
	}

	mgr := newTestManager(conn)
	defer mgr.Stop()

	// Create stream via Send, then retrieve from HashMap
	_ = mgr.Send(context.Background(), testNs, "test-obj", 1, nil)
	require.Eventually(t, func() bool {
		_, ok := mgr.streams.Get(streamKey(testNs, "test-obj"))
		return ok
	}, time.Second, 10*time.Millisecond)
	ms, _ := mgr.streams.Get(streamKey(testNs, "test-obj"))

	// Close
	ok := ms.close()
	assert.True(t, ok)

	// Wait for loop to exit
	select {
	case <-ms.done:
	case <-time.After(time.Second):
		t.Fatal("loop goroutine should exit after close")
	}

	// Double close returns false
	ok = ms.close()
	assert.False(t, ok)
}

func TestManagedStream_Close_DuringConnect(t *testing.T) {
	connectStarted := make(chan struct{}, 1)

	conn := &mockConnector{
		connectFunc: func(ctx context.Context) (core.ClientStream, error) {
			select {
			case connectStarted <- struct{}{}:
			default:
			}
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}

	mgr := newTestManager(conn)
	defer mgr.Stop()

	// Create stream via Send, then retrieve from HashMap
	_ = mgr.Send(context.Background(), testNs, "test-obj", 1, nil)
	<-connectStarted

	ms, _ := mgr.streams.Get(streamKey(testNs, "test-obj"))
	require.NotNil(t, ms)

	ms.close()

	select {
	case <-ms.done:
	case <-time.After(time.Second):
		t.Fatal("loop should exit when closed during connect")
	}
}

func TestManagedStream_Close_DuringRecv(t *testing.T) {
	recvStarted := make(chan struct{}, 1)

	conn := &mockConnector{
		connectFunc: func(ctx context.Context) (core.ClientStream, error) {
			return &mockClientStream{
				recvFunc: func() (context.Context, int32, []byte, error) {
					select {
					case recvStarted <- struct{}{}:
					default:
					}
					<-ctx.Done()
					return nil, 0, nil, ctx.Err()
				},
			}, nil
		},
	}

	mgr := newTestManager(conn)
	defer mgr.Stop()

	_ = mgr.Send(context.Background(), testNs, "test-obj", 1, nil)

	select {
	case <-recvStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("recv goroutine should start")
	}

	ms, _ := mgr.streams.Get(streamKey(testNs, "test-obj"))
	require.NotNil(t, ms)

	ms.close()

	select {
	case <-ms.done:
	case <-time.After(time.Second):
		t.Fatal("loop should exit when closed during recv")
	}
}

func TestManagedStream_Close_DrainQueue(t *testing.T) {
	var drainedCount atomic.Int32

	conn := &mockConnector{
		connectFunc: func(ctx context.Context) (core.ClientStream, error) {
			// Block connect forever so messages stay in queue
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}

	mgr := newTestManager(conn,
		WithSendErrorHandler(func(ns, objectKey string, ctx context.Context, api int32, data []byte, err error) {
			assert.ErrorIs(t, err, ErrStreamClosed)
			drainedCount.Add(1)
		}),
	)
	defer mgr.Stop()

	// Enqueue 3 messages (they'll sit in the queue since connect never succeeds)
	for i := range 3 {
		_ = mgr.Send(context.Background(), testNs, "test-obj", int32(i), nil)
	}

	// Wait for stream to exist, then close it → should drain all queued messages
	require.Eventually(t, func() bool {
		_, ok := mgr.streams.Get(streamKey(testNs, "test-obj"))
		return ok
	}, time.Second, 10*time.Millisecond)

	ms, _ := mgr.streams.Get(streamKey(testNs, "test-obj"))
	require.NotNil(t, ms)

	ms.close()

	select {
	case <-ms.done:
	case <-time.After(time.Second):
		t.Fatal("loop should exit after close")
	}

	assert.Equal(t, int32(3), drainedCount.Load(), "all queued messages should be drained")
}

func TestManagedStream_BackoffJitter(t *testing.T) {
	mgr := newTestManager(&mockConnector{},
		WithReconnectBackoff(100*time.Millisecond, 5*time.Second),
	)
	defer mgr.Stop()

	ctx, cancel := context.WithCancel(context.Background())
	ms := &managedStream{
		manager:        mgr,
		currentBackoff: 100 * time.Millisecond,
		ctx:            ctx,
		cancel:         cancel,
	}

	start := time.Now()
	ms.doBackoff()
	elapsed := time.Since(start)

	// With 100ms backoff and ±25% jitter: expected range ~75ms to ~125ms
	assert.Greater(t, elapsed, 50*time.Millisecond)
	assert.Less(t, elapsed, 200*time.Millisecond)

	// Backoff should grow
	assert.Greater(t, ms.currentBackoff, 100*time.Millisecond)
}

func TestManagedStream_BackoffInterruptible(t *testing.T) {
	mgr := newTestManager(&mockConnector{})
	defer mgr.Stop()

	ctx, cancel := context.WithCancel(context.Background())
	ms := &managedStream{
		manager:        mgr,
		currentBackoff: 10 * time.Second,
		ctx:            ctx,
		cancel:         cancel,
	}

	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	ms.doBackoff()
	elapsed := time.Since(start)

	assert.Less(t, elapsed, time.Second)
}

func TestManagedStream_RecvHandlerPanic(t *testing.T) {
	recvDone := make(chan struct{})

	conn := &mockConnector{
		connectFunc: func(ctx context.Context) (core.ClientStream, error) {
			recvCount := 0
			return &mockClientStream{
				recvFunc: func() (context.Context, int32, []byte, error) {
					recvCount++
					if recvCount <= 2 {
						return context.Background(), int32(recvCount), nil, nil //nolint:gosec // 测试计数器，无溢出风险
					}
					<-ctx.Done()
					return nil, 0, nil, ctx.Err()
				},
			}, nil
		},
	}

	var handled atomic.Int32
	mgr := newTestManager(conn,
		WithOnConnect(func(ns, objectKey string, header metadata.MD, send func(context.Context, int32, []byte) error) (ClientHandler, error) {
			return &testClientHandler{
				onRecv: func(ctx context.Context, api int32, data []byte) {
					n := handled.Add(1)
					if n == 1 {
						panic("test panic")
					}
					close(recvDone)
				},
			}, nil
		}),
	)
	defer mgr.Stop()

	_ = mgr.Send(context.Background(), testNs, "test-obj", 1, nil)

	select {
	case <-recvDone:
	case <-time.After(2 * time.Second):
		t.Fatal("recv loop should survive handler panic")
	}
}

func TestManagedStream_SendErrCb_Default(t *testing.T) {
	mgr := newTestManager(&mockConnector{})
	defer mgr.Stop()

	ctx, cancel := context.WithCancel(context.Background())
	ms := &managedStream{
		manager:   mgr,
		ns:        testNs,
		objectKey: "test-obj",
		ctx:       ctx,
		cancel:    cancel,
	}

	// Default handler should not panic
	assert.NotPanics(t, func() {
		ms.safeSendErrCb(&sendItem{ctx: context.Background(), api: 1, data: []byte("x")}, ErrStreamClosed)
	})
}

func TestManagedStream_Enqueue_Full(t *testing.T) {
	mgr := newTestManager(&mockConnector{},
		WithSendQueueSize(2),
	)
	defer mgr.Stop()

	ctx, cancel := context.WithCancel(context.Background())
	ms := &managedStream{
		manager:   mgr,
		ns:        testNs,
		objectKey: "test-obj",
		sendQ:     make(chan *sendItem, 2),
		ctx:       ctx,
		cancel:    cancel,
	}

	// Fill the queue
	err := ms.enqueue(context.Background(), 1, nil)
	assert.NoError(t, err)
	err = ms.enqueue(context.Background(), 2, nil)
	assert.NoError(t, err)

	// Third should fail
	err = ms.enqueue(context.Background(), 3, nil)
	assert.ErrorIs(t, err, ErrQueueFull)
}

// TestManagedStream_BuildConnectCtx verifies that buildConnectCtx injects
// ns/routeKey/objectKey automatically, and calls the optional ContextBuilder.
func TestManagedStream_BuildConnectCtx(t *testing.T) {
	var builtNs, builtObjectKey string
	mgr := newTestManager(&mockConnector{},
		WithContextBuilder(func(ctx context.Context, ns, objectKey string) context.Context {
			builtNs = ns
			builtObjectKey = objectKey
			return ctx
		}),
	)
	defer mgr.Stop()

	parentCtx, cancel := context.WithCancel(mgr.ctx)
	ms := &managedStream{
		manager:   mgr,
		ns:        "my-ns",
		objectKey: "user-123",
		routeKey:  "",
		ctx:       parentCtx,
		cancel:    cancel,
	}

	connectCtx := ms.buildConnectCtx()
	assert.NotNil(t, connectCtx)

	// ContextBuilder should have been called with correct ns and objectKey
	assert.Equal(t, "my-ns", builtNs)
	assert.Equal(t, "user-123", builtObjectKey)
}

// TestManagedStream_RouteKey verifies that a custom routeKey is used when set.
func TestManagedStream_RouteKey(t *testing.T) {
	routeKeyUsed := make(chan string, 1)
	conn := &mockConnector{
		connectFunc: func(ctx context.Context) (core.ClientStream, error) {
			// Verify the context was built correctly by checking via ContextBuilder
			return &mockClientStream{
				recvFunc: func() (context.Context, int32, []byte, error) {
					<-ctx.Done()
					return nil, 0, nil, ctx.Err()
				},
			}, nil
		},
	}

	mgr := newTestManager(conn,
		WithContextBuilder(func(ctx context.Context, ns, objectKey string) context.Context {
			// The routeKey is injected by the framework; capture it for verification
			// by passing it back as a value for test inspection
			routeKeyUsed <- "captured"
			return ctx
		}),
	)
	defer mgr.Stop()

	// Send with a custom routeKey
	err := mgr.Send(context.Background(), testNs, "obj-1", 1, nil, WithRouteKey("custom-route"))
	require.NoError(t, err)

	// Verify ContextBuilder was called (which means buildConnectCtx ran)
	select {
	case <-routeKeyUsed:
	case <-time.After(2 * time.Second):
		t.Fatal("ContextBuilder should be called during connect")
	}

	// Verify the stream has the custom routeKey set
	require.Eventually(t, func() bool {
		_, ok := mgr.streams.Get(streamKey(testNs, "obj-1"))
		return ok
	}, time.Second, 10*time.Millisecond)
	ms, _ := mgr.streams.Get(streamKey(testNs, "obj-1"))
	require.NotNil(t, ms)
	assert.Equal(t, "custom-route", ms.routeKey)
}

// --- OnConnect Tests ---

func TestManagedStream_OnConnect_HeaderAndSend(t *testing.T) {
	serverHeader := metadata.MD{"x-server-id": []string{"node-42"}}
	sentItems := make(chan int32, 10)

	conn := &mockConnector{
		connectFunc: func(ctx context.Context) (core.ClientStream, error) {
			return &mockClientStream{
				header: serverHeader,
				sendFunc: func(ctx context.Context, api int32, data []byte) error {
					sentItems <- api
					return nil
				},
				recvFunc: func() (context.Context, int32, []byte, error) {
					<-ctx.Done()
					return nil, 0, nil, ctx.Err()
				},
			}, nil
		},
	}

	var gotHeader metadata.MD
	mgr := newTestManager(conn,
		WithOnConnect(func(ns, objectKey string, header metadata.MD, send func(context.Context, int32, []byte) error) (ClientHandler, error) {
			gotHeader = header
			assert.Equal(t, testNs, ns)
			assert.Equal(t, "test-obj", objectKey)
			err := send(context.Background(), 99, []byte("init"))
			return nil, err
		}),
	)
	defer mgr.Stop()

	// Trigger stream creation and enqueue a regular message
	err := mgr.Send(context.Background(), testNs, "test-obj", 1, nil)
	require.NoError(t, err)

	// OnConnect init message (api=99) should arrive before the queued message (api=1)
	select {
	case api := <-sentItems:
		assert.Equal(t, int32(99), api, "OnConnect message should be sent first")
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for OnConnect message")
	}
	select {
	case api := <-sentItems:
		assert.Equal(t, int32(1), api, "queued message should follow OnConnect message")
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for queued message")
	}

	assert.Equal(t, serverHeader, gotHeader)
}

func TestManagedStream_OnConnect_CalledOnReconnect(t *testing.T) {
	var connectCount atomic.Int32
	var onConnectCount atomic.Int32

	conn := &mockConnector{
		connectFunc: func(ctx context.Context) (core.ClientStream, error) {
			n := connectCount.Add(1)
			return &mockClientStream{
				recvFunc: func() (context.Context, int32, []byte, error) {
					if n == 1 {
						time.Sleep(10 * time.Millisecond)
						return nil, 0, nil, errors.New("stream broken")
					}
					<-ctx.Done()
					return nil, 0, nil, ctx.Err()
				},
			}, nil
		},
	}

	mgr := newTestManager(conn,
		WithOnConnect(func(ns, objectKey string, header metadata.MD, send func(context.Context, int32, []byte) error) (ClientHandler, error) {
			onConnectCount.Add(1)
			return nil, nil
		}),
	)
	defer mgr.Stop()

	_ = mgr.Send(context.Background(), testNs, "test-obj", 1, nil)

	require.Eventually(t, func() bool {
		return onConnectCount.Load() >= 2
	}, 3*time.Second, 10*time.Millisecond,
		"OnConnect should be called on each (re)connection")
}

func TestManagedStream_OnConnect_Error_TriggersReconnect(t *testing.T) {
	var connectCount atomic.Int32
	var onConnectCalls atomic.Int32

	conn := &mockConnector{
		connectFunc: func(ctx context.Context) (core.ClientStream, error) {
			connectCount.Add(1)
			ms := newMockClientStream()
			ms.recvFunc = func() (context.Context, int32, []byte, error) {
				select {
				case <-ctx.Done():
					return nil, 0, nil, ctx.Err()
				case <-ms.closeCh:
					return nil, 0, nil, io.EOF
				}
			}
			return ms, nil
		},
	}

	mgr := newTestManager(conn,
		WithOnConnect(func(ns, objectKey string, header metadata.MD, send func(context.Context, int32, []byte) error) (ClientHandler, error) {
			n := onConnectCalls.Add(1)
			if n == 1 {
				return nil, errors.New("init failed")
			}
			return nil, nil
		}),
	)
	defer mgr.Stop()

	_ = mgr.Send(context.Background(), testNs, "test-obj", 1, nil)

	require.Eventually(t, func() bool {
		return connectCount.Load() >= 2
	}, 3*time.Second, 10*time.Millisecond,
		"OnConnect error should trigger reconnect")

	require.Eventually(t, func() bool {
		return onConnectCalls.Load() >= 2
	}, 3*time.Second, 10*time.Millisecond,
		"OnConnect should be retried after reconnect")
}

func TestManagedStream_OnConnect_Panic_TriggersReconnect(t *testing.T) {
	var connectCount atomic.Int32
	var onConnectCalls atomic.Int32

	conn := &mockConnector{
		connectFunc: func(ctx context.Context) (core.ClientStream, error) {
			connectCount.Add(1)
			ms := newMockClientStream()
			ms.recvFunc = func() (context.Context, int32, []byte, error) {
				select {
				case <-ctx.Done():
					return nil, 0, nil, ctx.Err()
				case <-ms.closeCh:
					return nil, 0, nil, io.EOF
				}
			}
			return ms, nil
		},
	}

	mgr := newTestManager(conn,
		WithOnConnect(func(ns, objectKey string, header metadata.MD, send func(context.Context, int32, []byte) error) (ClientHandler, error) {
			n := onConnectCalls.Add(1)
			if n == 1 {
				panic("init panic")
			}
			return nil, nil
		}),
	)
	defer mgr.Stop()

	_ = mgr.Send(context.Background(), testNs, "test-obj", 1, nil)

	require.Eventually(t, func() bool {
		return onConnectCalls.Load() >= 2
	}, 3*time.Second, 10*time.Millisecond,
		"OnConnect panic should trigger reconnect")
}

// --- OnDisconnect Tests ---

func TestManagedStream_OnDisconnect(t *testing.T) {
	disconnected := make(chan struct{}, 1)

	conn := &mockConnector{
		connectFunc: func(ctx context.Context) (core.ClientStream, error) {
			return &mockClientStream{
				recvFunc: func() (context.Context, int32, []byte, error) {
					time.Sleep(20 * time.Millisecond)
					return nil, 0, nil, errors.New("stream broken")
				},
			}, nil
		},
	}

	var disconnectCount atomic.Int32
	mgr := newTestManager(conn,
		WithOnConnect(func(ns, objectKey string, header metadata.MD, send func(context.Context, int32, []byte) error) (ClientHandler, error) {
			return &testClientHandler{
				onDisconnect: func() {
					disconnectCount.Add(1)
					select {
					case disconnected <- struct{}{}:
					default:
					}
				},
			}, nil
		}),
	)
	defer mgr.Stop()

	_ = mgr.Send(context.Background(), testNs, "test-obj", 1, nil)

	select {
	case <-disconnected:
	case <-time.After(2 * time.Second):
		t.Fatal("OnDisconnect should be called when stream disconnects")
	}

	require.Eventually(t, func() bool {
		return disconnectCount.Load() >= 2
	}, 3*time.Second, 50*time.Millisecond,
		"OnDisconnect should be called on each disconnection")
}

func TestManagedStream_OnDisconnect_CalledBeforeNewOnConnect(t *testing.T) {
	var events []string
	var mu sync.Mutex
	var connectCount atomic.Int32
	ready := make(chan struct{})

	conn := &mockConnector{
		connectFunc: func(ctx context.Context) (core.ClientStream, error) {
			n := connectCount.Add(1)
			return &mockClientStream{
				recvFunc: func() (context.Context, int32, []byte, error) {
					if n <= 2 {
						time.Sleep(20 * time.Millisecond)
						return nil, 0, nil, errors.New("stream broken")
					}
					<-ctx.Done()
					return nil, 0, nil, ctx.Err()
				},
			}, nil
		},
	}

	mgr := newTestManager(conn,
		WithOnConnect(func(ns, objectKey string, header metadata.MD, send func(context.Context, int32, []byte) error) (ClientHandler, error) {
			mu.Lock()
			events = append(events, "connect")
			mu.Unlock()
			return &testClientHandler{
				onDisconnect: func() {
					mu.Lock()
					events = append(events, "disconnect")
					if len(events) >= 4 {
						select {
						case ready <- struct{}{}:
						default:
						}
					}
					mu.Unlock()
				},
			}, nil
		}),
	)
	defer mgr.Stop()

	_ = mgr.Send(context.Background(), testNs, "test-obj", 1, nil)

	select {
	case <-ready:
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting for connect/disconnect cycle")
	}

	mu.Lock()
	defer mu.Unlock()
	// Events should alternate: connect, disconnect, connect, disconnect, ...
	for i, e := range events {
		if i%2 == 0 {
			assert.Equal(t, "connect", e, "event %d should be connect", i)
		} else {
			assert.Equal(t, "disconnect", e, "event %d should be disconnect", i)
		}
	}
}

func TestManagedStream_OnDisconnect_NilHandler(t *testing.T) {
	connected := make(chan struct{}, 1)

	conn := &mockConnector{
		connectFunc: func(ctx context.Context) (core.ClientStream, error) {
			return &mockClientStream{
				recvFunc: func() (context.Context, int32, []byte, error) {
					select {
					case connected <- struct{}{}:
					default:
					}
					<-ctx.Done()
					return nil, 0, nil, ctx.Err()
				},
			}, nil
		},
	}

	// OnConnect returns nil handler — OnDisconnect should not panic
	mgr := newTestManager(conn,
		WithOnConnect(func(ns, objectKey string, header metadata.MD, send func(context.Context, int32, []byte) error) (ClientHandler, error) {
			return nil, nil
		}),
	)

	_ = mgr.Send(context.Background(), testNs, "test-obj", 1, nil)

	select {
	case <-connected:
	case <-time.After(2 * time.Second):
		t.Fatal("should connect successfully with nil handler")
	}

	// Stop should not panic even with nil handler
	mgr.Stop()
}
