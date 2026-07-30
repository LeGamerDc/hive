package hostmgr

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

	err := mgr.Send(context.Background(), "host-1", 1, []byte("hello"))
	assert.NoError(t, err)

	waitForSend(t, delivered, 2*time.Second)
}

func TestManager_Send_QueueFull(t *testing.T) {
	conn := &mockConnector{
		connectFunc: func(ctx context.Context) (core.ClientStream, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}

	mgr := newTestManager(conn, WithSendQueueSize(2))
	defer mgr.Stop()

	err := mgr.Send(context.Background(), "host-1", 1, nil)
	assert.NoError(t, err)
	err = mgr.Send(context.Background(), "host-1", 2, nil)
	assert.NoError(t, err)

	err = mgr.Send(context.Background(), "host-1", 3, nil)
	assert.ErrorIs(t, err, ErrQueueFull)
}

func TestManager_Send_ManagerClosed(t *testing.T) {
	mgr := newTestManager(&mockConnector{})
	mgr.Stop()

	err := mgr.Send(context.Background(), "host-1", 1, nil)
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

	err := mgr.Send(context.Background(), "new-host", 42, nil)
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
			err := mgr.Send(context.Background(), "host-1", int32(i), nil) //nolint:gosec // 测试循环下标，无溢出风险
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
	err := mgr.Send(context.Background(), "host-1", 1, data)
	assert.NoError(t, err)

	select {
	case got := <-delivered:
		assert.Equal(t, []byte("hello"), got)
	case <-time.After(2 * time.Second):
		t.Fatal("message should be delivered")
	}
}

func TestManager_Remove_DrainQueue(t *testing.T) {
	var drainedCount atomic.Int32

	conn := &mockConnector{
		connectFunc: func(ctx context.Context) (core.ClientStream, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}

	mgr := newTestManager(conn,
		WithSendErrorHandler(func(hostID string, ctx context.Context, api int32, data []byte, err error) {
			drainedCount.Add(1)
		}),
	)
	defer mgr.Stop()

	_ = mgr.Send(context.Background(), "host-1", 1, nil)
	_ = mgr.Send(context.Background(), "host-1", 2, nil)

	require.Eventually(t, func() bool {
		_, ok := mgr.streams.Get("host-1")
		return ok
	}, time.Second, 10*time.Millisecond)

	mgr.Remove("host-1")

	_, exists := mgr.streams.Get("host-1")
	assert.False(t, exists)
	assert.Equal(t, int32(2), drainedCount.Load(), "queued messages should be drained on Remove")

	mgr.Remove("non-existent")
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
		WithSendErrorHandler(func(hostID string, ctx context.Context, api int32, data []byte, err error) {
			drainedCount.Add(1)
		}),
	)

	for i := range 3 {
		_ = mgr.Send(context.Background(), "host-"+string(rune('a'+i)), 1, nil)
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

func TestManager_Send_HostIsolation(t *testing.T) {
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

	_ = mgr.Send(context.Background(), "host-a", 1, []byte("host-a-msg"))
	_ = mgr.Send(context.Background(), "host-b", 1, []byte("host-b-msg"))

	require.Eventually(t, func() bool {
		return mgr.streams.Len() == 2
	}, time.Second, 10*time.Millisecond, "should have 2 independent streams for different hosts")

	received := make(map[string]bool)
	for range 2 {
		select {
		case msg := <-delivered:
			received[msg] = true
		case <-time.After(2 * time.Second):
			t.Fatal("both messages should be delivered")
		}
	}
	assert.True(t, received["host-a-msg"])
	assert.True(t, received["host-b-msg"])

	mgr.Remove("host-a")
	assert.Equal(t, 1, mgr.streams.Len(), "only host-a stream should be removed")
	_, exists := mgr.streams.Get("host-b")
	assert.True(t, exists, "host-b stream should still exist")
}

func TestManager_Iterate(t *testing.T) {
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

	mgr := newTestManager(conn, WithSendQueueSize(256))
	defer mgr.Stop()

	_ = mgr.Send(context.Background(), "host-a", 1, nil)
	_ = mgr.Send(context.Background(), "host-b", 1, nil)
	_ = mgr.Send(context.Background(), "host-c", 1, nil)

	require.Eventually(t, func() bool {
		return mgr.streams.Len() == 3
	}, time.Second, 10*time.Millisecond)

	visited := make(map[string]bool)
	mgr.Iterate(func(hostID string, send func(ctx context.Context, api int32, data []byte) error) bool {
		visited[hostID] = true
		return true
	})

	assert.Len(t, visited, 3)
	assert.True(t, visited["host-a"])
	assert.True(t, visited["host-b"])
	assert.True(t, visited["host-c"])
}

func TestManager_Iterate_StopEarly(t *testing.T) {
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

	mgr := newTestManager(conn, WithSendQueueSize(256))
	defer mgr.Stop()

	for i := range 10 {
		_ = mgr.Send(context.Background(), "host-"+string(rune('a'+i)), 1, nil)
	}

	require.Eventually(t, func() bool {
		return mgr.streams.Len() == 10
	}, time.Second, 10*time.Millisecond)

	count := 0
	mgr.Iterate(func(hostID string, send func(ctx context.Context, api int32, data []byte) error) bool {
		count++
		return count < 3
	})

	assert.Equal(t, 3, count, "should stop after visiting 3 hosts")
}

func TestManager_Iterate_SendViaCallback(t *testing.T) {
	sentItems := make(chan int32, 100)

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

	mgr := newTestManager(conn, WithSendQueueSize(256))
	defer mgr.Stop()

	_ = mgr.Send(context.Background(), "host-a", 1, nil)

	require.Eventually(t, func() bool {
		return mgr.streams.Len() == 1
	}, time.Second, 10*time.Millisecond)

	// Wait for initial message to be delivered
	select {
	case <-sentItems:
	case <-time.After(2 * time.Second):
		t.Fatal("initial message should be delivered")
	}

	mgr.Iterate(func(hostID string, send func(ctx context.Context, api int32, data []byte) error) bool {
		err := send(context.Background(), 99, []byte("broadcast"))
		assert.NoError(t, err)
		return true
	})

	select {
	case api := <-sentItems:
		assert.Equal(t, int32(99), api)
	case <-time.After(2 * time.Second):
		t.Fatal("message sent via Iterate callback should be delivered")
	}
}
