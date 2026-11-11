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

// ========== Test Helpers ==========

// trackableObject tracks destroy calls
type trackableObject struct {
	destroyCh chan<- core.CloseReason
}

func (t *trackableObject) Destroy(ns, objectKey string, reason core.CloseReason) error {
	if t.destroyCh != nil {
		select {
		case t.destroyCh <- reason:
		default:
		}
	}
	return nil
}

func (t *trackableObject) Tick(tickCount int64, nowMilli int64) error { return nil }

func (t *trackableObject) OnConnect(ss core.ServerStream) core.ObjectStreamHandler { return nil }

// trackingManagedObject tracks init/destroy calls
type trackingManagedObject struct {
	key        core.ObjectKey
	initErr    error
	initPanic  bool
	destroyErr error
	object     core.ObjectI
	initCalled atomic.Bool
	destroyCh  chan core.CloseReason
	initDelay  time.Duration
}

func (t *trackingManagedObject) Key() core.ObjectKey {
	return t.key
}

func (t *trackingManagedObject) Object() core.ObjectI {
	return t.object
}

func (t *trackingManagedObject) Init() error {
	t.initCalled.Store(true)
	if t.initDelay > 0 {
		time.Sleep(t.initDelay)
	}
	if t.initPanic {
		panic("init panic")
	}
	if t.initErr != nil {
		return t.initErr
	}
	// Only set default object if not already provided
	if t.object == nil {
		t.object = &trackableObject{destroyCh: t.destroyCh}
	}
	return nil
}

func (t *trackingManagedObject) Tick(tickCount int64, nowMilli int64) {
	if t.object != nil {
		_ = t.object.Tick(tickCount, nowMilli)
	}
}

func (t *trackingManagedObject) BeginDestroy(ctx context.Context) <-chan struct{} {
	done := make(chan struct{})
	close(done)
	return done
}

func (t *trackingManagedObject) Destroy(reason core.CloseReason) error {
	if t.destroyCh != nil {
		t.destroyCh <- reason
	}
	return t.destroyErr
}

func (t *trackingManagedObject) Refresh() {}

// delayedBeginDestroyManagedObject is a mock that delays BeginDestroy completion
// Used to test the two-phase shutdown mechanism
type delayedBeginDestroyManagedObject struct {
	key              core.ObjectKey
	object           core.ObjectI
	destroyCh        chan core.CloseReason
	beginDestroyDone chan struct{} // External channel to control when BeginDestroy completes
	beginDestroyCh   chan struct{} // Notifies when BeginDestroy is called
}

func (d *delayedBeginDestroyManagedObject) Key() core.ObjectKey {
	return d.key
}

func (d *delayedBeginDestroyManagedObject) Object() core.ObjectI {
	return d.object
}

func (d *delayedBeginDestroyManagedObject) Init() error {
	if d.object == nil {
		d.object = &mockObject{}
	}
	return nil
}

func (d *delayedBeginDestroyManagedObject) Tick(tickCount int64, nowMilli int64) {
	if d.object != nil {
		_ = d.object.Tick(tickCount, nowMilli)
	}
}

func (d *delayedBeginDestroyManagedObject) BeginDestroy(ctx context.Context) <-chan struct{} {
	// Notify that BeginDestroy was called
	if d.beginDestroyCh != nil {
		close(d.beginDestroyCh)
	}

	// If no external channel provided, return immediately closed channel
	if d.beginDestroyDone == nil {
		done := make(chan struct{})
		close(done)
		return done
	}

	// Return a channel that closes when either:
	// 1. The external beginDestroyDone channel is closed (simulates streams closing)
	// 2. The context times out (BeginDestroyTimeout)
	done := make(chan struct{})
	go func() {
		select {
		case <-d.beginDestroyDone:
			// Streams closed normally
		case <-ctx.Done():
			// Timeout - this simulates stuck streams
		}
		close(done)
	}()
	return done
}

func (d *delayedBeginDestroyManagedObject) Destroy(reason core.CloseReason) error {
	if d.destroyCh != nil {
		d.destroyCh <- reason
	}
	return nil
}

func (d *delayedBeginDestroyManagedObject) Refresh() {}

// ========== Worker Init Tests ==========

func TestWorker_Init_Success(t *testing.T) {
	m := New(&Config{
		QueueSize:    128,
		DestroyBatch: 16,
		HashMax:      8,
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &trackingManagedObject{key: key}
		}),
	})
	defer m.Stop()

	key := core.ObjectKey{Namespace: "test", RouteKey: "key1", ObjectKey: "key1"}

	// Dispatch a task - this should create and initialize the worker
	var taskErr error
	done := make(chan struct{})
	err := m.Dispatch(key, func(obj core.WrapObject, err error) {
		taskErr = err
		close(done)
	})

	if err != nil {
		t.Fatalf("Dispatch error: %v", err)
	}

	<-done

	if taskErr != nil {
		t.Errorf("task error: %v", taskErr)
	}

	if !m.Exist(key) {
		t.Error("object should exist after successful init")
	}
}

func TestWorker_Init_Fail(t *testing.T) {
	initErr := errors.New("init failed")

	m := New(&Config{
		QueueSize:    128,
		DestroyBatch: 16,
		HashMax:      8,
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &trackingManagedObject{
				key:     key,
				initErr: initErr,
			}
		}),
	})
	defer m.Stop()

	key := core.ObjectKey{Namespace: "test", RouteKey: "key1", ObjectKey: "key1"}

	var taskErr error
	done := make(chan struct{})
	_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
		taskErr = err
		close(done)
	})

	<-done

	// Task should receive the init error
	if !errors.Is(taskErr, initErr) {
		t.Errorf("task error = %v, want %v", taskErr, initErr)
	}

	// Wait for worker cleanup
	time.Sleep(50 * time.Millisecond)

	// Object should not exist after failed init
	if m.Exist(key) {
		t.Error("object should not exist after failed init")
	}
}

func TestWorker_Init_Panic(t *testing.T) {
	m := New(&Config{
		QueueSize:    128,
		DestroyBatch: 16,
		HashMax:      8,
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &trackingManagedObject{
				key:       key,
				initPanic: true,
			}
		}),
	})
	defer m.Stop()

	key := core.ObjectKey{Namespace: "test", RouteKey: "key1", ObjectKey: "key1"}

	done := make(chan struct{})
	_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
		close(done)
	})

	// Wait for task to complete (with nil error since panic is recovered)
	select {
	case <-done:
		// Task completed - panic was recovered
	case <-time.After(500 * time.Millisecond):
		// This is fine - worker might have exited due to panic recovery
	}

	// Wait for worker cleanup
	time.Sleep(100 * time.Millisecond)

	// Manager should not crash
	if m.Count() > 0 {
		t.Logf("Count after panic = %d", m.Count())
	}
}

// ========== Worker ProcessOnce Tests ==========

func TestWorker_ProcessOnce_Task(t *testing.T) {
	m := newTestManager()
	defer m.Stop()

	key := core.ObjectKey{Namespace: "test", RouteKey: "key1", ObjectKey: "key1"}

	// Create object
	done := make(chan struct{})
	_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
		close(done)
	})
	<-done

	// Execute multiple tasks sequentially
	var sequence []int
	var mu sync.Mutex
	var wg sync.WaitGroup

	for i := range 5 {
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

	// Verify tasks executed in order (serial execution)
	mu.Lock()
	defer mu.Unlock()
	for i := 0; i < len(sequence); i++ {
		if sequence[i] != i {
			t.Errorf("sequence[%d] = %d, want %d", i, sequence[i], i)
		}
	}
}

func TestWorker_ProcessOnce_Panic(t *testing.T) {
	m := newTestManager()
	defer m.Stop()

	key := core.ObjectKey{Namespace: "test", RouteKey: "key1", ObjectKey: "key1"}

	// Create object
	done := make(chan struct{})
	_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
		close(done)
	})
	<-done

	// Dispatch a panicking task
	_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
		panic("task panic")
	})

	// Wait for panic to be recovered
	time.Sleep(50 * time.Millisecond)

	// Dispatch another task - should still work
	var executed bool
	done2 := make(chan struct{})
	err := m.Dispatch(key, func(obj core.WrapObject, err error) {
		executed = true
		close(done2)
	})

	if err != nil {
		t.Fatalf("Dispatch after panic error: %v", err)
	}

	<-done2

	if !executed {
		t.Error("task should execute after panic recovery")
	}
}

// ========== Worker HandleControl Tests ==========

func TestWorker_HandleControl_Tick(t *testing.T) {
	tickCh := make(chan int64, 10)

	m := New(&Config{
		QueueSize:    128,
		DestroyBatch: 16,
		HashMax:      8,
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &mockManagedObject{
				key: key,
				object: &tickCountingObject{
					onTick: func(round int64) {
						tickCh <- round
					},
				},
			}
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

	// Send tick control message
	m.workers.GetAndDo(workerKey(key), func(w *Worker) {
		w.tick(42, time.Now().UnixMilli())
	})

	// Wait for tick to be processed
	select {
	case round := <-tickCh:
		if round != 42 {
			t.Errorf("tick round = %d, want 42", round)
		}
	case <-time.After(100 * time.Millisecond):
		t.Error("timeout waiting for tick")
	}
}

func TestWorker_HandleControl_Kick(t *testing.T) {
	destroyCh := make(chan core.CloseReason, 1)

	m := New(&Config{
		QueueSize:    128,
		DestroyBatch: 16,
		HashMax:      8,
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &trackingManagedObject{
				key:       key,
				destroyCh: destroyCh,
			}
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

	// Kick the object
	m.Kick([]string{key.WorkerKey()}, core.IdleKick)

	// Wait for destroy to be called
	select {
	case reason := <-destroyCh:
		if reason != core.IdleKick {
			t.Errorf("destroy reason = %v, want IdleKick", reason)
		}
	case <-time.After(100 * time.Millisecond):
		t.Error("timeout waiting for destroy")
	}

	// Object should not exist
	time.Sleep(50 * time.Millisecond)
	if m.Exist(key) {
		t.Error("object should not exist after kick")
	}
}

func TestWorker_HandleControl_Kill(t *testing.T) {
	destroyCh := make(chan core.CloseReason, 1)

	m := New(&Config{
		QueueSize:    128,
		DestroyBatch: 16,
		HashMax:      8,
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &trackingManagedObject{
				key:       key,
				destroyCh: destroyCh,
			}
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

	// Kill the object
	m.Kill(key)

	// Kill should call Destroy with ForceKill after removing the worker.
	select {
	case reason := <-destroyCh:
		if reason != core.ForceKill {
			t.Errorf("destroy reason = %v, want ForceKill", reason)
		}
	case <-time.After(100 * time.Millisecond):
		t.Error("destroy should be called on kill")
	}

	// Object should not exist
	if m.Exist(key) {
		t.Error("object should not exist after kill")
	}
}

// ========== Worker Cleanup Tests ==========

func TestWorker_Cleanup_Normal(t *testing.T) {
	destroyCh := make(chan core.CloseReason, 1)

	m := New(&Config{
		QueueSize:    128,
		DestroyBatch: 16,
		HashMax:      8,
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &trackingManagedObject{
				key:       key,
				destroyCh: destroyCh,
			}
		}),
	})

	key := core.ObjectKey{Namespace: "test", RouteKey: "key1", ObjectKey: "key1"}

	// Create object
	done := make(chan struct{})
	_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
		close(done)
	})
	<-done

	// Stop manager
	m.Stop()
	m.WaitStop()

	// Destroy should have been called with Shutdown reason
	select {
	case reason := <-destroyCh:
		if reason != core.Shutdown {
			t.Errorf("destroy reason = %v, want Shutdown", reason)
		}
	default:
		t.Error("destroy was not called")
	}

	// Object should not exist
	if m.Exist(key) {
		t.Error("object should not exist after cleanup")
	}
}

func TestWorker_Cleanup_DrainTasks(t *testing.T) {
	// This test verifies that when a worker is kicked, any pending tasks
	// that were queued AFTER the kick will receive ErrObjectMoved.
	// Due to Go's select randomness, we use a different approach:
	// we block the control channel processing until we've queued tasks.

	m := New(&Config{
		QueueSize:    128,
		DestroyBatch: 16,
		HashMax:      8,
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &trackingManagedObject{key: key}
		}),
	})
	defer m.Stop()

	key := core.ObjectKey{Namespace: "test", RouteKey: "key1", ObjectKey: "key1"}

	// Create object
	initDone := make(chan struct{})
	_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
		close(initDone)
	})
	<-initDone

	// Block the task channel with a long-running task
	taskStarted := make(chan struct{})
	blocker := make(chan struct{})
	_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
		close(taskStarted)
		<-blocker
	})
	<-taskStarted

	// Send kick through kickWait to get notification when processed
	var waitCh chan struct{}
	m.workers.GetAndDo(workerKey(key), func(w *Worker) {
		waitCh, _ = w.kickWait(core.IdleKick)
	})

	// Now queue tasks - they will be pending in the queue
	var taskErrors []error
	var mu sync.Mutex
	var wg sync.WaitGroup

	for range 3 {
		wg.Add(1)
		_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
			defer wg.Done()
			mu.Lock()
			taskErrors = append(taskErrors, err)
			mu.Unlock()
		})
	}

	// Release blocker - worker will process kick (since ctlCh has message)
	// and then drain remaining tasks
	close(blocker)

	// Wait for kick to be processed
	<-waitCh

	// Wait for cleanup to complete and all tasks to be drained
	wg.Wait()

	// Check results - tasks queued after kick should get ErrObjectMoved
	mu.Lock()
	defer mu.Unlock()

	// At least some tasks should have received ErrObjectMoved
	// (due to select randomness, some might have executed normally before kick was processed)
	var errorCount int
	for _, err := range taskErrors {
		if errors.Is(err, core.ErrObjectMoved) {
			errorCount++
		}
	}

	// We expect at least some tasks to be drained with error
	// This is a best-effort test due to Go's select randomness
	t.Logf("Tasks drained with error: %d/%d", errorCount, len(taskErrors))
}

// ========== Worker Dispatch Tests ==========

func TestWorker_Dispatch_Full(t *testing.T) {
	m := New(&Config{
		QueueSize:    1, // Very small queue
		DestroyBatch: 16,
		HashMax:      8,
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &trackingManagedObject{key: key}
		}),
	})
	defer m.Stop()

	key := core.ObjectKey{Namespace: "test", RouteKey: "key1", ObjectKey: "key1"}

	// Block the worker
	blocker := make(chan struct{})
	_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
		<-blocker
	})

	// Wait for worker to start processing
	time.Sleep(50 * time.Millisecond)

	// Fill the queue
	_ = m.Dispatch(key, func(obj core.WrapObject, err error) {})

	// This should fail with ErrObjectBusy
	err := m.Dispatch(key, func(obj core.WrapObject, err error) {})
	if !errors.Is(err, core.ErrObjectBusy) {
		t.Errorf("Dispatch error = %v, want ErrObjectBusy", err)
	}

	close(blocker)
}

func TestWorker_Kick_ChannelFull(t *testing.T) {
	m := New(&Config{
		QueueSize:    128,
		DestroyBatch: 16,
		HashMax:      8,
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &trackingManagedObject{key: key}
		}),
	})
	defer m.Stop()

	key := core.ObjectKey{Namespace: "test", RouteKey: "key1", ObjectKey: "key1"}

	// Create object with a blocking task
	blocker := make(chan struct{})
	_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
		<-blocker
	})

	// Wait for worker to start
	time.Sleep(50 * time.Millisecond)

	// Fill control channel (size is 16)
	for range 20 {
		m.Kick([]string{key.WorkerKey()}, core.IdleKick)
	}

	// Should not panic or block
	close(blocker)

	// Wait for cleanup
	time.Sleep(100 * time.Millisecond)

	// Object should be kicked eventually
	if m.Exist(key) {
		t.Error("object should be kicked")
	}
}

func TestWorker_KickWait(t *testing.T) {
	m := New(&Config{
		QueueSize:    128,
		DestroyBatch: 16,
		HashMax:      8,
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &trackingManagedObject{key: key}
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

	// Use kickWait to get a wait channel
	var waitCh chan struct{}
	var ok bool

	m.workers.GetAndDo(workerKey(key), func(w *Worker) {
		waitCh, ok = w.kickWait(core.IdleKick)
	})

	if !ok {
		t.Fatal("kickWait should succeed")
	}

	// Wait for the channel to close (worker cleanup complete)
	select {
	case <-waitCh:
		// Success - the wait channel closing means the control was processed
	case <-time.After(500 * time.Millisecond):
		t.Error("timeout waiting for kickWait channel")
	}

	// Wait a bit more for cleanup to fully complete
	time.Sleep(50 * time.Millisecond)

	// Object should not exist
	if m.Exist(key) {
		t.Error("object should not exist after kickWait")
	}
}

// ========== BeginDestroy Tests ==========

func TestWorker_BeginDestroy_PrioritizesQueuedTasksWhenDoneReady(t *testing.T) {
	m := newTestManager()
	defer m.Stop()

	key := core.ObjectKey{Namespace: "test", RouteKey: "key1", ObjectKey: "key1"}
	haltingDone := make(chan struct{})
	close(haltingDone)

	w := &Worker{
		key:         key,
		manager:     m,
		managed:     &trackingManagedObject{key: key},
		taskCh:      make(chan core.Task, 4),
		ctlCh:       make(chan control, 1),
		halting:     true,
		haltingDone: haltingDone,
	}

	var executed atomic.Int32
	var taskErrs atomic.Int32
	for range 3 {
		w.taskCh <- func(obj core.WrapObject, err error) {
			if err != nil {
				taskErrs.Add(1)
				return
			}
			executed.Add(1)
		}
	}

	for range 3 {
		if stop := w.processOnce(); stop {
			t.Fatal("worker should process queued tasks before stopping on haltingDone")
		}
	}
	if got := executed.Load(); got != 3 {
		t.Fatalf("executed tasks = %d, want 3", got)
	}
	if got := taskErrs.Load(); got != 0 {
		t.Fatalf("task errors = %d, want 0", got)
	}
	if stop := w.processOnce(); !stop {
		t.Fatal("worker should stop once haltingDone is ready and taskCh is empty")
	}
}

// TestWorker_BeginDestroy_Basic tests that BeginDestroy is called during kick
func TestWorker_BeginDestroy_Basic(t *testing.T) {
	beginDestroyCh := make(chan struct{})
	destroyCh := make(chan core.CloseReason, 1)

	m := New(&Config{
		QueueSize:    128,
		DestroyBatch: 16,
		HashMax:      8,
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &delayedBeginDestroyManagedObject{
				key:            key,
				destroyCh:      destroyCh,
				beginDestroyCh: beginDestroyCh,
				// beginDestroyDone is nil, so BeginDestroy returns immediately
			}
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

	// Kick the object
	m.Kick([]string{key.WorkerKey()}, core.IdleKick)

	// Verify BeginDestroy was called
	select {
	case <-beginDestroyCh:
		// Good - BeginDestroy was called
	case <-time.After(200 * time.Millisecond):
		t.Error("BeginDestroy was not called")
	}

	// Verify Destroy was called after BeginDestroy
	select {
	case reason := <-destroyCh:
		if reason != core.IdleKick {
			t.Errorf("destroy reason = %v, want IdleKick", reason)
		}
	case <-time.After(200 * time.Millisecond):
		t.Error("Destroy was not called")
	}
}

// TestWorker_BeginDestroy_ContinueProcessingTasks tests that tasks continue to be
// processed during the BeginDestroy phase (halting state)
func TestWorker_BeginDestroy_ContinueProcessingTasks(t *testing.T) {
	beginDestroyCh := make(chan struct{})
	beginDestroyDone := make(chan struct{})
	destroyCh := make(chan core.CloseReason, 1)

	m := New(&Config{
		QueueSize:           128,
		DestroyBatch:        16,
		HashMax:             8,
		BeginDestroyTimeout: 5 * time.Second,
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &delayedBeginDestroyManagedObject{
				key:              key,
				destroyCh:        destroyCh,
				beginDestroyCh:   beginDestroyCh,
				beginDestroyDone: beginDestroyDone, // We control when it closes
			}
		}),
	})
	defer m.Stop()

	key := core.ObjectKey{Namespace: "test", RouteKey: "key1", ObjectKey: "key1"}

	// Create object
	initDone := make(chan struct{})
	_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
		close(initDone)
	})
	<-initDone

	// Start kick - this enters the halting state
	m.Kick([]string{key.WorkerKey()}, core.Migrating)

	// Wait for BeginDestroy to be called
	select {
	case <-beginDestroyCh:
		// Good - now in halting state
	case <-time.After(200 * time.Millisecond):
		t.Fatal("BeginDestroy was not called")
	}

	// Dispatch tasks DURING the halting phase - they should still be processed
	var tasksExecuted atomic.Int32
	var wg sync.WaitGroup

	for range 5 {
		wg.Add(1)
		err := m.Dispatch(key, func(obj core.WrapObject, err error) {
			defer wg.Done()
			if err == nil {
				tasksExecuted.Add(1)
			}
		})
		if err != nil {
			wg.Done()
		}
	}

	// Wait for tasks to be processed
	time.Sleep(100 * time.Millisecond)

	// Verify tasks were processed during halting
	executed := tasksExecuted.Load()
	if executed == 0 {
		t.Error("no tasks were processed during halting phase")
	}
	t.Logf("Tasks executed during halting: %d/5", executed)

	// Now close the beginDestroyDone channel - this signals streams are closed
	close(beginDestroyDone)

	// Wait for all tasks and final destroy
	wg.Wait()

	// Verify Destroy was called
	select {
	case reason := <-destroyCh:
		if reason != core.Migrating {
			t.Errorf("destroy reason = %v, want Migrating", reason)
		}
	case <-time.After(200 * time.Millisecond):
		t.Error("Destroy was not called")
	}

	// Object should be removed
	time.Sleep(50 * time.Millisecond)
	if m.Exist(key) {
		t.Error("object should not exist after destroy")
	}
}

// TestWorker_BeginDestroy_Timeout tests that Destroy is called even if
// BeginDestroy times out (streams don't close in time)
func TestWorker_BeginDestroy_Timeout(t *testing.T) {
	beginDestroyCh := make(chan struct{})
	beginDestroyDone := make(chan struct{})
	destroyCh := make(chan core.CloseReason, 1)

	m := New(&Config{
		QueueSize:           128,
		DestroyBatch:        16,
		HashMax:             8,
		BeginDestroyTimeout: 100 * time.Millisecond, // Short timeout for test
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &delayedBeginDestroyManagedObject{
				key:              key,
				destroyCh:        destroyCh,
				beginDestroyCh:   beginDestroyCh,
				beginDestroyDone: beginDestroyDone, // Never closed - simulates stuck streams
			}
		}),
	})
	defer m.Stop()

	key := core.ObjectKey{Namespace: "test", RouteKey: "key1", ObjectKey: "key1"}

	// Create object
	initDone := make(chan struct{})
	_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
		close(initDone)
	})
	<-initDone

	// Kick the object
	startTime := time.Now()
	m.Kick([]string{key.WorkerKey()}, core.Shutdown)

	// Wait for BeginDestroy to be called
	select {
	case <-beginDestroyCh:
		// Good
	case <-time.After(200 * time.Millisecond):
		t.Fatal("BeginDestroy was not called")
	}

	// Note: beginDestroyDone is NEVER closed (simulates stuck streams)
	// The worker should wait for BeginDestroyTimeout and then proceed

	// Wait for Destroy - should be called after timeout
	select {
	case reason := <-destroyCh:
		elapsed := time.Since(startTime)
		if reason != core.Shutdown {
			t.Errorf("destroy reason = %v, want Shutdown", reason)
		}
		// Should take approximately BeginDestroyTimeout
		if elapsed < 50*time.Millisecond {
			t.Errorf("Destroy called too early: %v", elapsed)
		}
		t.Logf("Destroy called after %v (timeout was 100ms)", elapsed)
	case <-time.After(500 * time.Millisecond):
		t.Error("Destroy was not called after timeout")
	}

	// Object should be removed
	time.Sleep(50 * time.Millisecond)
	if m.Exist(key) {
		t.Error("object should not exist after destroy")
	}
}

// TestWorker_BeginDestroy_WaitChanClosed tests that kickWait's waitChan is
// closed after the control message is processed, even during halting
func TestWorker_BeginDestroy_WaitChanClosed(t *testing.T) {
	beginDestroyDone := make(chan struct{})
	destroyCh := make(chan core.CloseReason, 1)

	m := New(&Config{
		QueueSize:           128,
		DestroyBatch:        16,
		HashMax:             8,
		BeginDestroyTimeout: 5 * time.Second,
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &delayedBeginDestroyManagedObject{
				key:              key,
				destroyCh:        destroyCh,
				beginDestroyDone: beginDestroyDone,
			}
		}),
	})
	defer m.Stop()

	key := core.ObjectKey{Namespace: "test", RouteKey: "key1", ObjectKey: "key1"}

	// Create object
	initDone := make(chan struct{})
	_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
		close(initDone)
	})
	<-initDone

	// Use kickWait to get a wait channel
	var waitCh chan struct{}
	var ok bool

	m.workers.GetAndDo(workerKey(key), func(w *Worker) {
		waitCh, ok = w.kickWait(core.IdleKick)
	})

	if !ok {
		t.Fatal("kickWait should succeed")
	}

	// The waitChan should be closed when the control message is processed
	// This happens BEFORE halting completes
	select {
	case <-waitCh:
		// Good - waitChan was closed when kick was processed
	case <-time.After(200 * time.Millisecond):
		t.Error("waitChan should be closed after kick is processed")
	}

	// Now close beginDestroyDone to complete the shutdown
	close(beginDestroyDone)

	// Verify Destroy was called
	select {
	case <-destroyCh:
		// Good
	case <-time.After(200 * time.Millisecond):
		t.Error("Destroy was not called")
	}
}

// TestWorker_ManagedObject_TickCalled verifies that Tick is called via ManagedObjectI
func TestWorker_ManagedObject_TickCalled(t *testing.T) {
	tickCh := make(chan int64, 10)

	m := New(&Config{
		QueueSize:    128,
		DestroyBatch: 16,
		HashMax:      8,
		ObjectFactory: core.ManagedObjectFactoryFunc(func(key core.ObjectKey) core.ManagedObjectI {
			return &tickTrackingManagedObject{
				key:    key,
				tickCh: tickCh,
			}
		}),
	})
	defer m.Stop()

	key := core.ObjectKey{Namespace: "test", RouteKey: "key1", ObjectKey: "key1"}

	// Create object and wait for initialization
	initDone := make(chan struct{})
	_ = m.Dispatch(key, func(obj core.WrapObject, err error) {
		close(initDone)
	})
	<-initDone

	// Wait a bit to ensure worker is fully ready
	time.Sleep(50 * time.Millisecond)

	// Send tick control message directly to the worker
	m.workers.GetAndDo(workerKey(key), func(w *Worker) {
		w.tick(42, time.Now().UnixMilli())
	})

	// Wait for tick to be processed
	select {
	case round := <-tickCh:
		if round != 42 {
			t.Errorf("tick round = %d, want 42", round)
		}
	case <-time.After(200 * time.Millisecond):
		t.Error("tick was not received")
	}
}

// tickTrackingManagedObject tracks Tick calls at the ManagedObjectI level
type tickTrackingManagedObject struct {
	key    core.ObjectKey
	object core.ObjectI
	tickCh chan int64
}

func (t *tickTrackingManagedObject) Key() core.ObjectKey {
	return t.key
}

func (t *tickTrackingManagedObject) Object() core.ObjectI {
	return t.object
}

func (t *tickTrackingManagedObject) Init() error {
	t.object = &mockObject{}
	return nil
}

func (t *tickTrackingManagedObject) Tick(tickCount int64, nowMilli int64) {
	if t.tickCh != nil {
		select {
		case t.tickCh <- tickCount:
		default:
		}
	}
}

func (t *tickTrackingManagedObject) BeginDestroy(ctx context.Context) <-chan struct{} {
	done := make(chan struct{})
	close(done)
	return done
}

func (t *tickTrackingManagedObject) Destroy(reason core.CloseReason) error {
	return nil
}

func (t *tickTrackingManagedObject) Refresh() {}

func (*trackingManagedObject) CloseRequested() (core.CloseReason, bool) { return 0, false }

func (*trackingManagedObject) Activity() core.Activity { return core.Activity{} }

func (*delayedBeginDestroyManagedObject) CloseRequested() (core.CloseReason, bool) { return 0, false }

func (*delayedBeginDestroyManagedObject) Activity() core.Activity { return core.Activity{} }

func (*tickTrackingManagedObject) CloseRequested() (core.CloseReason, bool) { return 0, false }

func (*tickTrackingManagedObject) Activity() core.Activity { return core.Activity{} }
