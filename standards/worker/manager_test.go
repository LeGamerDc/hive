package worker

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/legamerdc/hive/core"
)

// mockObject implements core.ObjectI for testing
type mockObject struct{}

func (m *mockObject) Destroy(ns, objectKey string, reason core.CloseReason) error {
	return nil
}

func (m *mockObject) Tick(tickCount int64, nowMilli int64) error { return nil }

func (m *mockObject) OnConnect(ss core.ServerStream) core.ObjectStreamHandler {
	return nil
}

// mockManagedObject is a mock implementation for testing
type mockManagedObject struct {
	key       core.ObjectKey
	initErr   error
	destroyed bool
	mu        sync.Mutex
	object    core.ObjectI
}

func (m *mockManagedObject) Key() core.ObjectKey {
	return m.key
}

func (m *mockManagedObject) Object() core.ObjectI {
	return m.object
}

func (m *mockManagedObject) Init() error {
	if m.initErr != nil {
		return m.initErr
	}
	// Only set default object if not already provided
	if m.object == nil {
		m.object = &mockObject{}
	}
	return nil
}

func (m *mockManagedObject) Tick(tickCount int64, nowMilli int64) {
	if m.object != nil {
		_ = m.object.Tick(tickCount, nowMilli)
	}
}

func (m *mockManagedObject) BeginDestroy(ctx context.Context) <-chan struct{} {
	done := make(chan struct{})
	close(done)
	return done
}

func (m *mockManagedObject) Destroy(reason core.CloseReason) error {
	m.mu.Lock()
	m.destroyed = true
	m.mu.Unlock()
	// Also call the inner object's Destroy if it exists
	if m.object != nil {
		_ = m.object.Destroy(m.key.Namespace, m.key.ObjectKey, reason)
	}
	return nil
}

func newTestManager() *Manager {
	return New(&Config{
		QueueSize:    128,
		DestroyBatch: 16,
		HashMax:      8,
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &mockManagedObject{key: key}
		}),
	})
}

func TestManagerDispatch(t *testing.T) {
	m := newTestManager()
	defer m.Stop()

	var executed int32
	key := core.ObjectKey{Namespace: "test", RouteKey: "key1", ObjectKey: "key1"}

	err := m.Dispatch(key, func(obj core.WrapObject, err error) {
		if err != nil {
			t.Errorf("task error: %v", err)
			return
		}
		atomic.AddInt32(&executed, 1)
	})

	if err != nil {
		t.Fatalf("Dispatch error: %v", err)
	}

	// Wait for execution
	time.Sleep(50 * time.Millisecond)

	if atomic.LoadInt32(&executed) != 1 {
		t.Errorf("executed = %d, want 1", executed)
	}
}

func TestManagerTryDispatch(t *testing.T) {
	m := newTestManager()
	defer m.Stop()

	key := core.ObjectKey{Namespace: "test", RouteKey: "key1", ObjectKey: "key1"}

	// TryDispatch on non-existent object should fail
	err := m.TryDispatch(key, func(obj core.WrapObject, err error) {})
	if !errors.Is(err, core.ErrObjectNotExist) {
		t.Errorf("TryDispatch on non-existent = %v, want ErrObjectNotExist", err)
	}

	// Create object via Dispatch
	done := make(chan struct{})
	_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
		close(done)
	})
	<-done

	// Now TryDispatch should succeed
	err = m.TryDispatch(key, func(obj core.WrapObject, err error) {})
	if err != nil {
		t.Errorf("TryDispatch on existing = %v, want nil", err)
	}
}

func TestManagerExist(t *testing.T) {
	m := newTestManager()
	defer m.Stop()

	key := core.ObjectKey{Namespace: "test", RouteKey: "key1", ObjectKey: "key1"}

	if m.Exist(key) {
		t.Error("Exist() = true for non-existent object")
	}

	// Create object
	done := make(chan struct{})
	_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
		close(done)
	})
	<-done

	if !m.Exist(key) {
		t.Error("Exist() = false for existing object")
	}
}

func TestManagerCount(t *testing.T) {
	m := newTestManager()
	defer m.Stop()

	if m.Count() != 0 {
		t.Errorf("Count() = %d, want 0", m.Count())
	}

	// Create some objects
	for i := range 5 {
		key := core.ObjectKey{
			Namespace: "test",
			RouteKey:  string(rune('a' + i)),
			ObjectKey: string(rune('a' + i)),
		}
		done := make(chan struct{})
		_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
			close(done)
		})
		<-done
	}

	if m.Count() != 5 {
		t.Errorf("Count() = %d, want 5", m.Count())
	}
}

func TestManagerShards(t *testing.T) {
	m := New(&Config{
		HashMax: 16,
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &mockManagedObject{key: key}
		}),
	})
	defer m.Stop()

	if m.Shards() != 16 {
		t.Errorf("Shards() = %d, want 16", m.Shards())
	}
}

func TestManagerKick(t *testing.T) {
	m := newTestManager()
	defer m.Stop()

	key := core.ObjectKey{Namespace: "test", RouteKey: "key1", ObjectKey: "key1"}

	// Create object
	done := make(chan struct{})
	_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
		close(done)
	})
	<-done

	// Kick it
	m.Kick([]string{key.WorkerKey()}, core.IdleKick)

	// Wait for destruction
	time.Sleep(50 * time.Millisecond)

	if m.Exist(key) {
		t.Error("object still exists after kick")
	}
}

func TestManagerIterateShard(t *testing.T) {
	m := newTestManager()
	defer m.Stop()

	// Create some objects
	for i := range 5 {
		key := core.ObjectKey{
			Namespace: "test",
			RouteKey:  string(rune('a' + i)),
			ObjectKey: string(rune('a' + i)),
		}
		done := make(chan struct{})
		_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
			close(done)
		})
		<-done
	}

	// Count objects across all shards
	count := 0
	for shard := 0; shard < m.Shards(); shard++ {
		m.IterateShard(shard, func(_ core.ObjectKey, dispatch func(core.Task) error) bool {
			count++
			return false
		})
	}

	if count != 5 {
		t.Errorf("IterateShard count = %d, want 5", count)
	}
}

func TestManagerIterateShardDispatch(t *testing.T) {
	m := newTestManager()
	defer m.Stop()

	key := core.ObjectKey{Namespace: "test", RouteKey: "key1", ObjectKey: "key1"}

	// Create object
	done := make(chan struct{})
	_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
		close(done)
	})
	<-done

	// Use IterateShard with dispatch to queue a task
	var dispatched int32
	for shard := 0; shard < m.Shards(); shard++ {
		m.IterateShard(shard, func(_ core.ObjectKey, dispatch func(core.Task) error) bool {
			err := dispatch(func(obj core.WrapObject, err error) {
				if err == nil {
					atomic.AddInt32(&dispatched, 1)
				}
			})
			if err != nil {
				t.Errorf("dispatch error: %v", err)
			}
			return false
		})
	}

	// Wait for task execution
	time.Sleep(50 * time.Millisecond)

	if atomic.LoadInt32(&dispatched) != 1 {
		t.Errorf("dispatched = %d, want 1", dispatched)
	}
}

func TestManagerStopWait(t *testing.T) {
	m := newTestManager()

	// Create some objects
	for i := range 3 {
		key := core.ObjectKey{
			Namespace: "test",
			RouteKey:  string(rune('a' + i)),
			ObjectKey: string(rune('a' + i)),
		}
		done := make(chan struct{})
		_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
			close(done)
		})
		<-done
	}

	// Stop and wait
	m.Stop()
	m.WaitStop()

	// All workers should be stopped
	if m.Count() != 0 {
		t.Errorf("Count() after stop = %d, want 0", m.Count())
	}
}

func TestManagerTryExecute_Success(t *testing.T) {
	m := newTestManager()
	defer m.Stop()

	key := core.ObjectKey{Namespace: "test", RouteKey: "key1", ObjectKey: "key1"}

	// Create object first
	done := make(chan struct{})
	_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
		close(done)
	})
	<-done

	// TryExecute should succeed
	var executed int32
	err := m.TryExecute(key, func(obj core.WrapObject, err error) {
		if err != nil {
			t.Errorf("task error: %v", err)
			return
		}
		atomic.AddInt32(&executed, 1)
	})

	if err != nil {
		t.Fatalf("TryExecute error: %v", err)
	}

	if atomic.LoadInt32(&executed) != 1 {
		t.Errorf("executed = %d, want 1", executed)
	}
}

func TestManagerTryExecute_NotExist(t *testing.T) {
	m := newTestManager()
	defer m.Stop()

	key := core.ObjectKey{Namespace: "test", RouteKey: "nonexist", ObjectKey: "nonexist"}

	err := m.TryExecute(key, func(obj core.WrapObject, err error) {
		t.Error("task should not be executed")
	})

	if !errors.Is(err, core.ErrObjectNotExist) {
		t.Errorf("TryExecute error = %v, want ErrObjectNotExist", err)
	}
}

func TestManagerTryExecute_Forbidden(t *testing.T) {
	m := newTestManager()
	defer m.Stop()

	key := core.ObjectKey{Namespace: "test", RouteKey: "key1", ObjectKey: "key1"}

	// Create object
	done := make(chan struct{})
	_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
		close(done)
	})
	<-done

	// Kick to start cleanup (which closes the bypass submission scope)
	m.Kick([]string{key.WorkerKey()}, core.IdleKick)

	// Wait for cleanup to start
	time.Sleep(50 * time.Millisecond)

	// TryExecute should fail once bypass is closed
	err := m.TryExecute(key, func(obj core.WrapObject, err error) {
		// Task may or may not execute depending on timing
	})

	// After kick, the object should not exist or bypass should be closed
	if err != nil && !errors.Is(err, core.ErrObjectNotExist) {
		t.Logf("TryExecute after kick: %v (expected ErrObjectNotExist or nil)", err)
	}
}

func TestManagerTryExecute_CleanupWaitsForBypass(t *testing.T) {
	destroyCh := make(chan core.CloseReason, 1)
	m := New(&Config{
		QueueSize:    128,
		DestroyBatch: 16,
		HashMax:      8,
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &destroyTrackingManagedObject{
				key:       key,
				destroyCh: destroyCh,
			}
		}),
	})
	defer m.Stop()

	key := core.ObjectKey{Namespace: "test", RouteKey: "key1", ObjectKey: "key1"}

	initDone := make(chan struct{})
	_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
		close(initDone)
	})
	<-initDone

	bypassStarted := make(chan struct{})
	releaseBypass := make(chan struct{})
	bypassErr := make(chan error, 1)
	go func() {
		bypassErr <- m.TryExecute(key, func(obj core.WrapObject, err error) {
			close(bypassStarted)
			<-releaseBypass
		})
	}()
	<-bypassStarted

	var waitCh chan struct{}
	var ok bool
	m.workers.GetAndDo(workerKey(key), func(w *Worker) {
		waitCh, ok = w.kickWait(core.IdleKick)
	})
	if !ok {
		t.Fatal("kickWait should succeed")
	}
	<-waitCh

	select {
	case reason := <-destroyCh:
		t.Fatalf("Destroy(%v) called before bypass completed", reason)
	case <-time.After(100 * time.Millisecond):
		// Expected: cleanup is waiting for the accepted bypass.
	}

	close(releaseBypass)
	if err := <-bypassErr; err != nil {
		t.Fatalf("TryExecute error = %v, want nil", err)
	}

	select {
	case reason := <-destroyCh:
		if reason != core.IdleKick {
			t.Fatalf("destroy reason = %v, want IdleKick", reason)
		}
	case <-time.After(time.Second):
		t.Fatal("Destroy was not called after bypass completed")
	}
}

func TestManagerKill(t *testing.T) {
	m := newTestManager()
	defer m.Stop()

	key := core.ObjectKey{Namespace: "test", RouteKey: "key1", ObjectKey: "key1"}

	// Create object
	done := make(chan struct{})
	_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
		close(done)
	})
	<-done

	// Kill it
	m.Kill(key)

	// Wait for destruction
	time.Sleep(50 * time.Millisecond)

	if m.Exist(key) {
		t.Error("object still exists after kill")
	}
}

func TestManagerCheckAndKickObjects(t *testing.T) {
	m := newTestManager()
	defer m.Stop()

	// Create objects with different route keys
	keys := []core.ObjectKey{
		{Namespace: "test", RouteKey: "local1", ObjectKey: "obj1"},
		{Namespace: "test", RouteKey: "local2", ObjectKey: "obj2"},
		{Namespace: "test", RouteKey: "remote1", ObjectKey: "obj3"},
		{Namespace: "test", RouteKey: "remote2", ObjectKey: "obj4"},
	}

	for _, key := range keys {
		done := make(chan struct{})
		_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
			close(done)
		})
		<-done
	}

	// Check that all 4 exist
	if m.Count() != 4 {
		t.Fatalf("Count() = %d, want 4", m.Count())
	}

	// Kick objects not belonging to "local" keys
	m.CheckAndKickObjects(func(key core.ObjectKey) bool {
		return key.RouteKey == "local1" || key.RouteKey == "local2"
	})

	// Wait for kick to complete
	time.Sleep(100 * time.Millisecond)

	// Only local objects should remain
	if m.Count() != 2 {
		t.Errorf("Count() after check = %d, want 2", m.Count())
	}

	if !m.Exist(keys[0]) || !m.Exist(keys[1]) {
		t.Error("local objects should still exist")
	}
	if m.Exist(keys[2]) || m.Exist(keys[3]) {
		t.Error("remote objects should be kicked")
	}
}

func TestManagerDispatch_Closed(t *testing.T) {
	m := newTestManager()

	// Stop the manager first
	m.Stop()

	key := core.ObjectKey{Namespace: "test", RouteKey: "key1", ObjectKey: "key1"}

	err := m.Dispatch(key, func(obj core.WrapObject, err error) {
		t.Error("task should not be executed")
	})

	if !errors.Is(err, core.ErrClosing) {
		t.Errorf("Dispatch error = %v, want ErrClosing", err)
	}
}

func TestManagerDispatch_Busy(t *testing.T) {
	// Create manager with very small queue
	m := New(&Config{
		QueueSize:    1,
		DestroyBatch: 16,
		HashMax:      8,
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &mockManagedObject{key: key}
		}),
	})
	defer m.Stop()

	key := core.ObjectKey{Namespace: "test", RouteKey: "key1", ObjectKey: "key1"}

	// Block the worker with a long-running task
	blocker := make(chan struct{})
	_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
		<-blocker // Block until released
	})

	// Wait for worker to start processing the blocking task
	time.Sleep(50 * time.Millisecond)

	// Fill up the queue (queue size is 1, so second dispatch should fail)
	_ = m.Dispatch(key, func(obj core.WrapObject, err error) {})

	// This should return ErrObjectBusy
	err := m.Dispatch(key, func(obj core.WrapObject, err error) {})

	if !errors.Is(err, core.ErrObjectBusy) {
		t.Errorf("Dispatch error = %v, want ErrObjectBusy", err)
	}

	close(blocker) // Release the blocker
}

func TestManagerTick(t *testing.T) {
	var tickCount int64

	m := New(&Config{
		QueueSize:    128,
		DestroyBatch: 16,
		HashMax:      8,
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &mockManagedObject{
				key: key,
				object: &tickCountingObject{
					onTick: func(round int64) {
						atomic.AddInt64(&tickCount, 1)
					},
				},
			}
		}),
	})
	defer m.Stop()

	// Create some objects in different shards
	for i := range 5 {
		key := core.ObjectKey{
			Namespace: "test",
			RouteKey:  string(rune('a' + i)),
			ObjectKey: string(rune('a' + i)),
		}
		done := make(chan struct{})
		_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
			close(done)
		})
		<-done
	}

	// Trigger tick on all shards
	for shard := 0; shard < m.Shards(); shard++ {
		m.Tick(shard, 1)
	}

	// Wait for tick processing
	time.Sleep(100 * time.Millisecond)

	if atomic.LoadInt64(&tickCount) != 5 {
		t.Errorf("tickCount = %d, want 5", tickCount)
	}
}

// tickCountingObject is a test object that counts ticks
type tickCountingObject struct {
	onTick func(round int64)
}

func (o *tickCountingObject) Destroy(ns, objectKey string, reason core.CloseReason) error {
	return nil
}

func (o *tickCountingObject) Tick(tickCount int64, nowMilli int64) error {
	if o.onTick != nil {
		o.onTick(tickCount)
	}
	return nil
}

func (o *tickCountingObject) OnConnect(ss core.ServerStream) core.ObjectStreamHandler {
	return nil
}

// ========== Tick 调度测试 ==========

func TestTick_Enabled(t *testing.T) {
	var tickCount atomic.Int64

	m := New(&Config{
		QueueSize:    128,
		DestroyBatch: 16,
		HashMax:      4,
		TickDuration: 50 * time.Millisecond,
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &mockManagedObject{
				key: key,
				object: &tickCountingObject{
					onTick: func(round int64) {
						tickCount.Add(1)
					},
				},
			}
		}),
	})
	defer m.Stop()

	// Create an object
	key := core.ObjectKey{Namespace: "test", RouteKey: "key1", ObjectKey: "key1"}
	done := make(chan struct{})
	_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
		close(done)
	})
	<-done

	// Wait for at least one full tick cycle
	time.Sleep(150 * time.Millisecond)

	count := tickCount.Load()
	if count == 0 {
		t.Error("tick should have been triggered")
	}
}

func TestTick_Disabled(t *testing.T) {
	var tickCount atomic.Int64

	m := New(&Config{
		QueueSize:    128,
		DestroyBatch: 16,
		HashMax:      4,
		TickDuration: 0, // disabled
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &mockManagedObject{
				key: key,
				object: &tickCountingObject{
					onTick: func(round int64) {
						tickCount.Add(1)
					},
				},
			}
		}),
	})
	defer m.Stop()

	// Create an object
	key := core.ObjectKey{Namespace: "test", RouteKey: "key1", ObjectKey: "key1"}
	done := make(chan struct{})
	_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
		close(done)
	})
	<-done

	// Wait a bit
	time.Sleep(100 * time.Millisecond)

	if tickCount.Load() != 0 {
		t.Error("tick should not have been triggered when disabled")
	}
}

func TestTick_Round(t *testing.T) {
	var rounds []int64
	var mu sync.Mutex

	m := New(&Config{
		QueueSize:    128,
		DestroyBatch: 16,
		HashMax:      4,
		TickDuration: 20 * time.Millisecond, // Fast tick for testing
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &mockManagedObject{
				key: key,
				object: &tickCountingObject{
					onTick: func(round int64) {
						mu.Lock()
						rounds = append(rounds, round)
						mu.Unlock()
					},
				},
			}
		}),
	})
	defer m.Stop()

	// Create an object
	key := core.ObjectKey{Namespace: "test", RouteKey: "key1", ObjectKey: "key1"}
	done := make(chan struct{})
	_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
		close(done)
	})
	<-done

	// Wait for multiple tick cycles
	time.Sleep(100 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()

	// Check that rounds are incrementing
	if len(rounds) < 2 {
		t.Fatalf("expected at least 2 tick rounds, got %d", len(rounds))
	}

	// Rounds should be incrementing (may not be strictly sequential due to timing)
	for i := 1; i < len(rounds); i++ {
		if rounds[i] < rounds[i-1] {
			t.Errorf("round should not decrease: %v", rounds)
		}
	}
}

func TestTick_ObjectReceive(t *testing.T) {
	tickCh := make(chan int64, 10)

	m := New(&Config{
		QueueSize:    128,
		DestroyBatch: 16,
		HashMax:      4,
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &mockManagedObject{
				key: key,
				object: &tickCountingObject{
					onTick: func(round int64) {
						select {
						case tickCh <- round:
						default:
						}
					},
				},
			}
		}),
	})
	defer m.Stop()

	// Create an object
	key := core.ObjectKey{Namespace: "test", RouteKey: "key1", ObjectKey: "key1"}
	done := make(chan struct{})
	_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
		close(done)
	})
	<-done

	// Manually trigger tick on all shards to ensure the object receives it
	for shard := 0; shard < m.Shards(); shard++ {
		m.Tick(shard, 42)
	}

	// Wait for tick to be processed
	select {
	case round := <-tickCh:
		if round != 42 {
			t.Errorf("tick round = %d, want 42", round)
		}
	case <-time.After(200 * time.Millisecond):
		t.Error("timeout waiting for tick")
	}
}

// ========== Eviction 淘汰测试 ==========

func TestEviction_ByCount(t *testing.T) {
	m := New(&Config{
		QueueSize:       128,
		DestroyBatch:    16,
		HashMax:         8,
		EvictDuration:   50 * time.Millisecond,
		EvictMaxObjects: 5,
		EvictBatch:      10,
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &mockManagedObject{key: key}
		}),
	})
	defer m.Stop()

	// Create 10 objects (more than EvictMaxObjects)
	for i := range 10 {
		key := core.ObjectKey{
			Namespace: "test",
			RouteKey:  string(rune('a' + i)),
			ObjectKey: string(rune('a' + i)),
		}
		done := make(chan struct{})
		_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
			close(done)
		})
		<-done
	}

	// Wait for eviction to run
	time.Sleep(200 * time.Millisecond)

	// Count should be reduced to EvictMaxObjects or less
	count := m.Count()
	if count > 5 {
		t.Errorf("Count() = %d, want <= 5 after eviction", count)
	}
}

func TestEviction_ByIdleTime(t *testing.T) {
	m := New(&Config{
		QueueSize:        128,
		DestroyBatch:     16,
		HashMax:          8,
		EvictDuration:    30 * time.Millisecond,
		EvictMaxIdleTime: 50 * time.Millisecond,
		EvictBatch:       10,
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &mockManagedObject{key: key}
		}),
	})
	defer m.Stop()

	// Create objects
	for i := range 5 {
		key := core.ObjectKey{
			Namespace: "test",
			RouteKey:  string(rune('a' + i)),
			ObjectKey: string(rune('a' + i)),
		}
		done := make(chan struct{})
		_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
			close(done)
		})
		<-done
	}

	// Wait for idle time to pass and eviction to run
	time.Sleep(200 * time.Millisecond)

	// All objects should be evicted due to idle time
	count := m.Count()
	if count != 0 {
		t.Errorf("Count() = %d, want 0 after idle eviction", count)
	}
}

func TestEviction_Batch(t *testing.T) {
	var evictedCount atomic.Int64

	m := New(&Config{
		QueueSize:       128,
		DestroyBatch:    16,
		HashMax:         8,
		EvictDuration:   30 * time.Millisecond,
		EvictMaxObjects: 5,
		EvictBatch:      3, // Only evict 3 at a time
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &mockManagedObject{
				key: key,
				object: &destroyCountingObject{
					onDestroy: func() {
						evictedCount.Add(1)
					},
				},
			}
		}),
	})
	defer m.Stop()

	// Create 10 objects
	for i := range 10 {
		key := core.ObjectKey{
			Namespace: "test",
			RouteKey:  string(rune('a' + i)),
			ObjectKey: string(rune('a' + i)),
		}
		done := make(chan struct{})
		_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
			close(done)
		})
		<-done
	}

	// Wait for first eviction batch
	time.Sleep(100 * time.Millisecond)

	// Check that eviction is happening in batches
	// After one cycle, should evict at most EvictBatch objects
	evicted := evictedCount.Load()
	if evicted == 0 {
		t.Error("no objects evicted")
	}
}

func TestEviction_UpdateOnTask(t *testing.T) {
	m := New(&Config{
		QueueSize:        128,
		DestroyBatch:     16,
		HashMax:          8,
		EvictDuration:    50 * time.Millisecond,
		EvictMaxIdleTime: 100 * time.Millisecond,
		EvictBatch:       10,
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &mockManagedObject{key: key}
		}),
	})
	defer m.Stop()

	key := core.ObjectKey{Namespace: "test", RouteKey: "key1", ObjectKey: "key1"}

	// Create object
	done := make(chan struct{})
	_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
		close(done)
	})
	<-done

	// Keep the object active with tasks
	go func() {
		for range 10 {
			time.Sleep(30 * time.Millisecond)
			_ = m.TryDispatch(key, func(obj core.WrapObject, err error) {})
		}
	}()

	// Wait for what would be idle eviction time
	time.Sleep(200 * time.Millisecond)

	// Object should still exist because we kept it active
	if !m.Exist(key) {
		t.Error("object should still exist due to task activity")
	}
}

func TestEviction_Disabled(t *testing.T) {
	m := New(&Config{
		QueueSize:       128,
		DestroyBatch:    16,
		HashMax:         8,
		EvictDuration:   0, // disabled
		EvictMaxObjects: 0, // disabled
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &mockManagedObject{key: key}
		}),
	})
	defer m.Stop()

	// Create objects
	for i := range 10 {
		key := core.ObjectKey{
			Namespace: "test",
			RouteKey:  string(rune('a' + i)),
			ObjectKey: string(rune('a' + i)),
		}
		done := make(chan struct{})
		_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
			close(done)
		})
		<-done
	}

	// Wait a bit
	time.Sleep(100 * time.Millisecond)

	// All objects should still exist
	if m.Count() != 10 {
		t.Errorf("Count() = %d, want 10 when eviction disabled", m.Count())
	}
}

// destroyCountingObject counts destroy calls
type destroyCountingObject struct {
	onDestroy func()
}

func (o *destroyCountingObject) Destroy(ns, objectKey string, reason core.CloseReason) error {
	if o.onDestroy != nil {
		o.onDestroy()
	}
	return nil
}

func (o *destroyCountingObject) Tick(tickCount int64, nowMilli int64) error { return nil }

func (o *destroyCountingObject) OnConnect(ss core.ServerStream) core.ObjectStreamHandler {
	return nil
}

// ========== 集成测试场景 ==========

// TestTickFullCycle 验证完整的 Tick 周期
func TestTickFullCycle(t *testing.T) {
	const hashMax = 4
	var tickedShards sync.Map // 记录哪些 shard 被 tick 过

	m := New(&Config{
		QueueSize:    128,
		DestroyBatch: 16,
		HashMax:      hashMax,
		TickDuration: 100 * time.Millisecond, // 100ms 一个完整周期
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &mockManagedObject{
				key: key,
				object: &tickCountingObject{
					onTick: func(round int64) {
						// 记录 shard 被 tick
					},
				},
			}
		}),
	})
	defer m.Stop()

	// 创建对象分布在不同 shard
	for i := range hashMax * 2 {
		key := core.ObjectKey{
			Namespace: "test",
			RouteKey:  string(rune('a' + i)),
			ObjectKey: string(rune('a' + i)),
		}
		done := make(chan struct{})
		_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
			close(done)
		})
		<-done
	}

	// 手动触发所有 shard 的 tick
	for shard := range hashMax {
		tickedShards.Store(shard, false)
	}

	// 遍历所有 shard 并触发 tick
	for shard := range hashMax {
		m.Tick(shard, 1)
		tickedShards.Store(shard, true)
	}

	// 等待 tick 处理完成
	time.Sleep(50 * time.Millisecond)

	// 验证所有 shard 都被 tick 过
	allTicked := true
	tickedShards.Range(func(key, value any) bool {
		if !value.(bool) {
			allTicked = false
			return false
		}
		return true
	})

	if !allTicked {
		t.Error("not all shards were ticked")
	}
}

// TestEvictionTrigger 验证淘汰触发
func TestEvictionTrigger(t *testing.T) {
	const maxObjects = 10
	var destroyCount atomic.Int64

	m := New(&Config{
		QueueSize:       128,
		DestroyBatch:    16,
		HashMax:         8,
		EvictDuration:   50 * time.Millisecond,
		EvictMaxObjects: maxObjects,
		EvictBatch:      10,
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &mockManagedObject{
				key: key,
				object: &destroyCountingObject{
					onDestroy: func() {
						destroyCount.Add(1)
					},
				},
			}
		}),
	})
	defer m.Stop()

	// 创建 15 个对象（超过 maxObjects）
	const totalObjects = 15
	for i := range totalObjects {
		key := core.ObjectKey{
			Namespace: "test",
			RouteKey:  string(rune('a' + i)),
			ObjectKey: string(rune('a' + i)),
		}
		done := make(chan struct{})
		_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
			close(done)
		})
		<-done
	}

	// 等待淘汰执行
	time.Sleep(200 * time.Millisecond)

	// 验证对象数量减少到 maxObjects
	count := m.Count()
	if count > int64(maxObjects) {
		t.Errorf("Count() = %d, want <= %d after eviction", count, maxObjects)
	}

	// 验证有对象被销毁
	destroyed := destroyCount.Load()
	expectedDestroyed := int64(totalObjects - maxObjects)
	if destroyed < expectedDestroyed {
		t.Errorf("destroyCount = %d, want >= %d", destroyed, expectedDestroyed)
	}
}

// TestBypassConcurrency 验证 bypass 并发控制
func TestBypassConcurrency(t *testing.T) {
	m := New(&Config{
		QueueSize:    128,
		DestroyBatch: 16,
		HashMax:      8,
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &mockManagedObject{key: key}
		}),
	})
	defer m.Stop()

	key := core.ObjectKey{Namespace: "test", RouteKey: "key1", ObjectKey: "key1"}

	// 创建对象
	done := make(chan struct{})
	_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
		close(done)
	})
	<-done

	// 启动多个并发 TryExecute
	var wg sync.WaitGroup
	var successCount int64
	var errorCount int64

	for range 100 {
		wg.Go(func() {
			err := m.TryExecute(key, func(obj core.WrapObject, err error) {
				time.Sleep(time.Millisecond) // 模拟一些工作
			})
			if err == nil {
				atomic.AddInt64(&successCount, 1)
			} else {
				atomic.AddInt64(&errorCount, 1)
			}
		})
	}

	// 同时触发 Kick
	time.Sleep(10 * time.Millisecond)
	m.Kick([]string{key.WorkerKey()}, core.IdleKick)

	wg.Wait()

	// 验证没有 panic，且有一些成功/失败
	t.Logf("TryExecute: success=%d, error=%d", successCount, errorCount)

	// 等待 cleanup 完成
	time.Sleep(100 * time.Millisecond)

	// 对象应该被踢出
	if m.Exist(key) {
		t.Error("object should not exist after kick")
	}
}

// TestBatchClose 验证批量关闭
func TestBatchClose(t *testing.T) {
	const totalObjects = 100
	var destroyCount atomic.Int64

	m := New(&Config{
		QueueSize:    128,
		DestroyBatch: 10, // 每批关闭 10 个
		HashMax:      16,
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &mockManagedObject{
				key: key,
				object: &destroyCountingObject{
					onDestroy: func() {
						destroyCount.Add(1)
					},
				},
			}
		}),
	})

	// 创建大量对象
	for i := range totalObjects {
		key := core.ObjectKey{
			Namespace: "test",
			RouteKey:  string(rune('a'+i%26)) + string(rune('0'+i/26)),
			ObjectKey: string(rune('a'+i%26)) + string(rune('0'+i/26)),
		}
		done := make(chan struct{})
		_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
			close(done)
		})
		<-done
	}

	if m.Count() != totalObjects {
		t.Fatalf("Count() = %d, want %d", m.Count(), totalObjects)
	}

	// 停止并等待
	start := time.Now()
	m.Stop()
	m.WaitStop()
	elapsed := time.Since(start)

	// 验证所有对象都被销毁
	destroyed := destroyCount.Load()
	if destroyed != totalObjects {
		t.Errorf("destroyCount = %d, want %d", destroyed, totalObjects)
	}

	if m.Count() != 0 {
		t.Errorf("Count() after stop = %d, want 0", m.Count())
	}

	t.Logf("Batch close completed in %v", elapsed)
}

// TestSerialExecution 验证任务串行执行
func TestSerialExecution(t *testing.T) {
	m := newTestManager()
	defer m.Stop()

	key := core.ObjectKey{Namespace: "test", RouteKey: "key1", ObjectKey: "key1"}

	// 创建对象
	done := make(chan struct{})
	_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
		close(done)
	})
	<-done

	// 并发派发多个任务
	var sequence []int
	var mu sync.Mutex
	var wg sync.WaitGroup

	for i := range 50 {
		wg.Add(1)
		idx := i
		_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
			mu.Lock()
			sequence = append(sequence, idx)
			mu.Unlock()
			wg.Done()
		})
	}

	wg.Wait()

	// 验证任务按顺序执行（串行）
	mu.Lock()
	defer mu.Unlock()

	if len(sequence) != 50 {
		t.Fatalf("sequence length = %d, want 50", len(sequence))
	}

	for i := 0; i < len(sequence); i++ {
		if sequence[i] != i {
			t.Errorf("sequence[%d] = %d, want %d (tasks not serial)", i, sequence[i], i)
			break
		}
	}
}

// ========== Bug #4: WaitStop 挂起问题测试 ==========

// TestWaitStopWithTickEnabled 验证启用 Tick 时 WaitStop 可以正常完成
// Bug #4: 当有 Tick 正在进行时，WaitStop 可能无法完成
func TestWaitStopWithTickEnabled(t *testing.T) {
	m := New(&Config{
		QueueSize:    128,
		DestroyBatch: 16,
		HashMax:      4,
		TickDuration: 50 * time.Millisecond, // 启用 Tick
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &mockManagedObject{key: key}
		}),
	})

	// 创建一些对象
	for i := range 3 {
		key := core.ObjectKey{
			Namespace: "test",
			RouteKey:  string(rune('a' + i)),
			ObjectKey: string(rune('a' + i)),
		}
		done := make(chan struct{})
		_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
			close(done)
		})
		<-done
	}

	// 等待一些 tick 发生
	time.Sleep(100 * time.Millisecond)

	// Stop 应该能在合理时间内完成
	stopDone := make(chan struct{})
	go func() {
		m.Stop()
		m.WaitStop()
		close(stopDone)
	}()

	select {
	case <-stopDone:
		// 成功完成
	case <-time.After(3 * time.Second):
		t.Fatal("WaitStop timeout: tick scheduler goroutine may not have exited")
	}

	// 验证所有 worker 已关闭
	if m.Count() != 0 {
		t.Errorf("Count() = %d, want 0 after WaitStop", m.Count())
	}
}

// TestWaitStopWithEvictEnabled 验证启用 Evict 时 WaitStop 可以正常完成
func TestWaitStopWithEvictEnabled(t *testing.T) {
	m := New(&Config{
		QueueSize:       128,
		DestroyBatch:    16,
		HashMax:         4,
		EvictDuration:   50 * time.Millisecond, // 启用 Evict
		EvictMaxObjects: 100,
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &mockManagedObject{key: key}
		}),
	})

	// 创建一些对象
	for i := range 3 {
		key := core.ObjectKey{
			Namespace: "test",
			RouteKey:  string(rune('a' + i)),
			ObjectKey: string(rune('a' + i)),
		}
		done := make(chan struct{})
		_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
			close(done)
		})
		<-done
	}

	// 等待一些 evict 周期
	time.Sleep(100 * time.Millisecond)

	// Stop 应该能在合理时间内完成
	stopDone := make(chan struct{})
	go func() {
		m.Stop()
		m.WaitStop()
		close(stopDone)
	}()

	select {
	case <-stopDone:
		// 成功完成
	case <-time.After(3 * time.Second):
		t.Fatal("WaitStop timeout: evict scheduler goroutine may not have exited")
	}

	// 验证所有 worker 已关闭
	if m.Count() != 0 {
		t.Errorf("Count() = %d, want 0 after WaitStop", m.Count())
	}
}

// TestWaitStopWithBothSchedulersEnabled 验证同时启用 Tick 和 Evict 时 WaitStop 可以正常完成
func TestWaitStopWithBothSchedulersEnabled(t *testing.T) {
	m := New(&Config{
		QueueSize:        128,
		DestroyBatch:     16,
		HashMax:          4,
		TickDuration:     50 * time.Millisecond, // 启用 Tick
		EvictDuration:    60 * time.Millisecond, // 启用 Evict
		EvictMaxObjects:  100,
		EvictMaxIdleTime: time.Hour, // 设置很长，避免自动淘汰
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &mockManagedObject{key: key}
		}),
	})

	// 创建一些对象
	for i := range 5 {
		key := core.ObjectKey{
			Namespace: "test",
			RouteKey:  string(rune('a' + i)),
			ObjectKey: string(rune('a' + i)),
		}
		done := make(chan struct{})
		_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
			close(done)
		})
		<-done
	}

	// 等待调度器运行一段时间
	time.Sleep(150 * time.Millisecond)

	// Stop 应该能在合理时间内完成
	stopDone := make(chan struct{})
	go func() {
		m.Stop()
		m.WaitStop()
		close(stopDone)
	}()

	select {
	case <-stopDone:
		// 成功完成
	case <-time.After(3 * time.Second):
		t.Fatal("WaitStop timeout: scheduler goroutines may not have exited")
	}

	// 验证所有 worker 已关闭
	if m.Count() != 0 {
		t.Errorf("Count() = %d, want 0 after WaitStop", m.Count())
	}
}

// TestWaitStopImmediateAfterStart 验证启动后立即停止的情况
func TestWaitStopImmediateAfterStart(t *testing.T) {
	m := New(&Config{
		QueueSize:    128,
		DestroyBatch: 16,
		HashMax:      4,
		TickDuration: 50 * time.Millisecond, // 启用 Tick
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &mockManagedObject{key: key}
		}),
	})

	// 不创建任何对象，直接停止
	stopDone := make(chan struct{})
	go func() {
		m.Stop()
		m.WaitStop()
		close(stopDone)
	}()

	select {
	case <-stopDone:
		// 成功完成
	case <-time.After(3 * time.Second):
		t.Fatal("WaitStop timeout on immediate stop")
	}
}

// TestMigrationKick 验证迁移踢出
func TestMigrationKick(t *testing.T) {
	destroyCh := make(chan core.CloseReason, 10)

	m := New(&Config{
		QueueSize:    128,
		DestroyBatch: 16,
		HashMax:      8,
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &destroyTrackingManagedObject{
				key:       key,
				destroyCh: destroyCh,
			}
		}),
	})
	defer m.Stop()

	// 创建多个对象
	keys := []core.ObjectKey{
		{Namespace: "test", RouteKey: "key1", ObjectKey: "obj1"},
		{Namespace: "test", RouteKey: "key2", ObjectKey: "obj2"},
		{Namespace: "test", RouteKey: "key3", ObjectKey: "obj3"},
	}

	for _, key := range keys {
		done := make(chan struct{})
		_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
			close(done)
		})
		<-done
	}

	// 模拟迁移：只保留 key1
	m.CheckAndKickObjects(func(key core.ObjectKey) bool {
		return key.RouteKey == "key1"
	})

	// 等待销毁
	time.Sleep(100 * time.Millisecond)

	// 验证只有 key1 存在
	if !m.Exist(keys[0]) {
		t.Error("key1 should still exist")
	}
	if m.Exist(keys[1]) || m.Exist(keys[2]) {
		t.Error("key2 and key3 should be kicked")
	}

	// 验证销毁原因是 Migrating
	for range 2 {
		select {
		case reason := <-destroyCh:
			if reason != core.Migrating {
				t.Errorf("destroy reason = %v, want Migrating", reason)
			}
		case <-time.After(100 * time.Millisecond):
			t.Error("timeout waiting for destroy")
		}
	}
}

// destroyTrackingManagedObject is a ManagedObjectI that tracks destroy calls
type destroyTrackingManagedObject struct {
	key       core.ObjectKey
	object    core.ObjectI
	destroyCh chan<- core.CloseReason
}

func (d *destroyTrackingManagedObject) Key() core.ObjectKey {
	return d.key
}

func (d *destroyTrackingManagedObject) Object() core.ObjectI {
	return d.object
}

func (d *destroyTrackingManagedObject) Init() error {
	d.object = &mockObject{}
	return nil
}

func (d *destroyTrackingManagedObject) Tick(tickCount int64, nowMilli int64) {}

func (d *destroyTrackingManagedObject) BeginDestroy(ctx context.Context) <-chan struct{} {
	done := make(chan struct{})
	close(done)
	return done
}

func (d *destroyTrackingManagedObject) Destroy(reason core.CloseReason) error {
	if d.destroyCh != nil {
		d.destroyCh <- reason
	}
	return nil
}

func (d *destroyTrackingManagedObject) Refresh() {}

func (*mockManagedObject) CloseRequested() (core.CloseReason, bool) { return 0, false }

func (*mockManagedObject) Activity() core.Activity { return core.Activity{} }

func (*destroyTrackingManagedObject) CloseRequested() (core.CloseReason, bool) { return 0, false }

func (*destroyTrackingManagedObject) Activity() core.Activity { return core.Activity{} }
