package streammgr

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/legamerdc/hive/core"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testNs = "test-ns"

// --- Manager Tests ---

func TestManager_Send_Enqueue(t *testing.T) {
	delivered := make(chan struct{}, 1)
	conn := &mockConnector{
		connectFunc: func(ctx context.Context) (core.ClientStream, error) {
			return &mockClientStream{
				sendFunc: func(ctx context.Context, api int32, data []byte) error {
					delivered <- struct{}{}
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

	// Send returns nil immediately (async enqueue)
	err := mgr.Send(context.Background(), testNs, "obj-1", 1, []byte("hello"))
	assert.NoError(t, err)

	// Message is delivered asynchronously
	waitForSend(t, delivered, 2*time.Second)
}

func TestManager_Send_QueueFull(t *testing.T) {
	conn := &mockConnector{
		connectFunc: func(ctx context.Context) (core.ClientStream, error) {
			// Block connect so messages accumulate in queue
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}

	mgr := newTestManager(conn, WithSendQueueSize(2))
	defer mgr.Stop()

	// First 2 should succeed
	err := mgr.Send(context.Background(), testNs, "obj-1", 1, nil)
	assert.NoError(t, err)
	err = mgr.Send(context.Background(), testNs, "obj-1", 2, nil)
	assert.NoError(t, err)

	// Third should return ErrQueueFull
	err = mgr.Send(context.Background(), testNs, "obj-1", 3, nil)
	assert.ErrorIs(t, err, ErrQueueFull)
}

func TestManager_Send_ManagerClosed(t *testing.T) {
	mgr := newTestManager(&mockConnector{})
	mgr.Stop()

	err := mgr.Send(context.Background(), testNs, "obj-1", 1, nil)
	assert.ErrorIs(t, err, ErrManagerClosed)
}

func TestManager_Send_AutoCreate(t *testing.T) {
	delivered := make(chan int32, 1)
	conn := &mockConnector{
		connectFunc: func(ctx context.Context) (core.ClientStream, error) {
			return &mockClientStream{
				sendFunc: func(ctx context.Context, api int32, data []byte) error {
					delivered <- api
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

	// First Send auto-creates stream, message delivered after connect
	err := mgr.Send(context.Background(), testNs, "new-obj", 42, nil)
	assert.NoError(t, err)

	select {
	case api := <-delivered:
		assert.Equal(t, int32(42), api)
	case <-time.After(2 * time.Second):
		t.Fatal("auto-created stream should deliver the message")
	}
}

func TestManager_Send_Concurrent(t *testing.T) {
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

	mgr := newTestManager(conn, WithSendQueueSize(256))
	defer mgr.Stop()

	var wg sync.WaitGroup
	var errCount atomic.Int32

	for i := range 100 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			err := mgr.Send(context.Background(), testNs, "obj-1", int32(i), nil) //nolint:gosec // 测试循环下标，无溢出风险
			if err != nil {
				errCount.Add(1)
			}
		}(i)
	}

	wg.Wait()
	assert.Equal(t, int32(0), errCount.Load(), "all sends should succeed with large enough queue")
}

func TestManager_Send_DataOwnership(t *testing.T) {
	delivered := make(chan []byte, 1)
	conn := &mockConnector{
		connectFunc: func(ctx context.Context) (core.ClientStream, error) {
			return &mockClientStream{
				sendFunc: func(ctx context.Context, api int32, data []byte) error {
					cp := make([]byte, len(data))
					copy(cp, data)
					delivered <- cp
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

	data := []byte("hello")
	err := mgr.Send(context.Background(), testNs, "obj-1", 1, data)
	assert.NoError(t, err)

	select {
	case got := <-delivered:
		assert.Equal(t, []byte("hello"), got, "data should be delivered correctly when caller follows the zero-copy contract")
	case <-time.After(2 * time.Second):
		t.Fatal("message should be delivered")
	}
}

func TestManager_Remove_DrainQueue(t *testing.T) {
	var drainedCount atomic.Int32

	conn := &mockConnector{
		connectFunc: func(ctx context.Context) (core.ClientStream, error) {
			// Block connect so messages stay in queue
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}

	mgr := newTestManager(conn,
		WithSendErrorHandler(func(ns, objectKey string, ctx context.Context, api int32, data []byte, err error) {
			drainedCount.Add(1)
		}),
	)
	defer mgr.Stop()

	// Create stream and enqueue messages
	_ = mgr.Send(context.Background(), testNs, "obj-1", 1, nil)
	_ = mgr.Send(context.Background(), testNs, "obj-1", 2, nil)

	// Wait for stream to exist
	require.Eventually(t, func() bool {
		_, ok := mgr.streams.Get(streamKey(testNs, "obj-1"))
		return ok
	}, time.Second, 10*time.Millisecond)

	// Remove blocks until loop exits; drains queue via SendErrorHandler
	mgr.Remove(testNs, "obj-1")

	_, exists := mgr.streams.Get(streamKey(testNs, "obj-1"))
	assert.False(t, exists)
	assert.Equal(t, int32(2), drainedCount.Load(), "queued messages should be drained on Remove")

	// Remove non-existent is no-op
	mgr.Remove(testNs, "non-existent")
}

func TestManager_Stop_DrainAll(t *testing.T) {
	var drainedCount atomic.Int32

	conn := &mockConnector{
		connectFunc: func(ctx context.Context) (core.ClientStream, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}

	mgr := newTestManager(conn,
		WithSendErrorHandler(func(ns, objectKey string, ctx context.Context, api int32, data []byte, err error) {
			drainedCount.Add(1)
		}),
	)

	// Create multiple streams with messages
	for i := range 3 {
		_ = mgr.Send(context.Background(), testNs, "obj-"+string(rune('a'+i)), 1, nil)
	}

	require.Eventually(t, func() bool {
		return mgr.streams.Len() == 3
	}, time.Second, 10*time.Millisecond)

	done := make(chan struct{})
	go func() {
		mgr.Stop()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop should not hang")
	}

	assert.Equal(t, 0, mgr.streams.Len())
	assert.Equal(t, int32(3), drainedCount.Load(), "all queued messages should be drained on Stop")
}

// TestManager_Send_NsIsolation verifies that streams with the same objectKey
// but different namespaces are managed independently.
func TestManager_Send_NsIsolation(t *testing.T) {
	var connectCalls atomic.Int32
	delivered := make(chan string, 10)

	conn := &mockConnector{
		connectFunc: func(ctx context.Context) (core.ClientStream, error) {
			connectCalls.Add(1)
			return &mockClientStream{
				sendFunc: func(ctx context.Context, api int32, data []byte) error {
					delivered <- string(data)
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

	// Send to same objectKey but different namespaces
	_ = mgr.Send(context.Background(), "ns-a", "shared-key", 1, []byte("ns-a-msg"))
	_ = mgr.Send(context.Background(), "ns-b", "shared-key", 1, []byte("ns-b-msg"))

	// Both streams should have been created independently
	require.Eventually(t, func() bool {
		return mgr.streams.Len() == 2
	}, time.Second, 10*time.Millisecond, "should have 2 independent streams for different ns")

	// Both messages should be delivered
	received := make(map[string]bool)
	for range 2 {
		select {
		case msg := <-delivered:
			received[msg] = true
		case <-time.After(2 * time.Second):
			t.Fatal("both messages should be delivered")
		}
	}
	assert.True(t, received["ns-a-msg"], "ns-a message should be delivered")
	assert.True(t, received["ns-b-msg"], "ns-b message should be delivered")

	// Remove one namespace's stream should not affect the other
	mgr.Remove("ns-a", "shared-key")
	assert.Equal(t, 1, mgr.streams.Len(), "only ns-a stream should be removed")
	_, exists := mgr.streams.Get(streamKey("ns-b", "shared-key"))
	assert.True(t, exists, "ns-b stream should still exist")
}

// --- Eviction Tests ---

func TestEviction_IdleTimeout(t *testing.T) {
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

	mgr := newTestManager(conn,
		WithMaxIdleTime(100*time.Millisecond),
		WithEvictInterval(50*time.Millisecond),
	)
	defer mgr.Stop()

	_ = mgr.Send(context.Background(), testNs, "idle-obj", 1, nil)
	require.Eventually(t, func() bool {
		_, ok := mgr.streams.Get(streamKey(testNs, "idle-obj"))
		return ok
	}, time.Second, 10*time.Millisecond)

	require.Eventually(t, func() bool {
		_, ok := mgr.streams.Get(streamKey(testNs, "idle-obj"))
		return !ok
	}, 2*time.Second, 50*time.Millisecond, "idle stream should be evicted")
}

func TestEviction_SendRefreshesEvictor(t *testing.T) {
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

	mgr := newTestManager(conn,
		WithMaxIdleTime(100*time.Millisecond),
		WithEvictInterval(50*time.Millisecond),
		WithSendQueueSize(1024),
	)
	defer mgr.Stop()

	_ = mgr.Send(context.Background(), testNs, "active-obj", 1, nil)

	stopSend := make(chan struct{})
	go func() {
		for {
			select {
			case <-stopSend:
				return
			default:
				_ = mgr.Send(context.Background(), testNs, "active-obj", 1, nil)
				time.Sleep(30 * time.Millisecond)
			}
		}
	}()
	defer close(stopSend)

	time.Sleep(300 * time.Millisecond)

	_, exists := mgr.streams.Get(streamKey(testNs, "active-obj"))
	assert.True(t, exists, "actively used stream should not be evicted")
}

func TestEviction_RecvRefreshesEvictor(t *testing.T) {
	conn := &mockConnector{
		connectFunc: func(ctx context.Context) (core.ClientStream, error) {
			return &mockClientStream{
				recvFunc: func() (context.Context, int32, []byte, error) {
					select {
					case <-time.After(30 * time.Millisecond):
						return context.Background(), 1, []byte("ping"), nil
					case <-ctx.Done():
						return nil, 0, nil, ctx.Err()
					}
				},
			}, nil
		},
	}

	mgr := newTestManager(conn,
		WithMaxIdleTime(100*time.Millisecond),
		WithEvictInterval(50*time.Millisecond),
	)
	defer mgr.Stop()

	_ = mgr.Send(context.Background(), testNs, "recv-obj", 1, nil)

	time.Sleep(300 * time.Millisecond)

	_, exists := mgr.streams.Get(streamKey(testNs, "recv-obj"))
	assert.True(t, exists, "stream with active recv should not be evicted")
}

func TestEviction_QueuedButIdle(t *testing.T) {
	var drainedCount atomic.Int32

	conn := &mockConnector{
		connectFunc: func(ctx context.Context) (core.ClientStream, error) {
			// Block connect so messages pile up in queue
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}

	mgr := newTestManager(conn,
		WithMaxIdleTime(100*time.Millisecond),
		WithEvictInterval(50*time.Millisecond),
		WithSendErrorHandler(func(ns, objectKey string, ctx context.Context, api int32, data []byte, err error) {
			drainedCount.Add(1)
		}),
	)
	defer mgr.Stop()

	_ = mgr.Send(context.Background(), testNs, "queued-obj", 1, nil)
	_ = mgr.Send(context.Background(), testNs, "queued-obj", 2, nil)

	// Even with messages in queue, stream should be evicted when idle
	require.Eventually(t, func() bool {
		_, ok := mgr.streams.Get(streamKey(testNs, "queued-obj"))
		return !ok
	}, 2*time.Second, 50*time.Millisecond, "queued but idle stream should be evicted")

	// Drained messages should trigger SendErrorHandler (drainQueue runs async in loop goroutine)
	require.Eventually(t, func() bool {
		return drainedCount.Load() >= 2
	}, 2*time.Second, 50*time.Millisecond, "drained messages should call SendErrorHandler")
}
