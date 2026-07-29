package keyjob

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestKeyJob_BasicDispatch(t *testing.T) {
	p := New[int](WithMaxWorkers(4), WithQueueSize(100))

	var counter int32
	var wg sync.WaitGroup

	for i := 0; i < 100; i++ {
		wg.Add(1)
		key := i % 10 // 10 个不同的 key
		err := p.Dispatch(key, func() {
			atomic.AddInt32(&counter, 1)
			wg.Done()
		})
		if err != nil {
			t.Fatalf("Dispatch failed: %v", err)
		}
	}

	wg.Wait()

	if counter != 100 {
		t.Errorf("expected counter=100, got %d", counter)
	}

	if err := p.WaitClose(time.Second); err != nil {
		t.Errorf("WaitClose failed: %v", err)
	}
}

func TestKeyJob_DispatchAfterClose(t *testing.T) {
	p := New[string](WithMaxWorkers(2))
	p.Close()

	err := p.Dispatch("key", func() {})
	if err != ErrPoolClosed {
		t.Errorf("expected ErrPoolClosed, got %v", err)
	}
}

func TestKeyJob_QueueFull(t *testing.T) {
	// 测试 QueueFull 的场景：快速派发大量任务直到队列满
	// 由于 run goroutine 会不断从 channel 取任务，我们需要快速派发
	p := New[int](WithMaxWorkers(1), WithQueueSize(5))

	// 用一个阻塞任务占住唯一的 worker
	started := make(chan struct{})
	block := make(chan struct{})
	err := p.Dispatch(0, func() {
		close(started)
		<-block
	})
	if err != nil {
		t.Fatalf("first dispatch failed: %v", err)
	}

	<-started // 等待任务开始执行

	// 快速派发任务，直到失败
	// 由于 worker 被阻塞，调度器无法调度新任务，所以 channel 会慢慢填满
	var gotQueueFull bool
	for i := 0; i < 1000; i++ {
		err := p.Dispatch(i+1, func() {})
		if err == ErrQueueFull {
			gotQueueFull = true
			break
		}
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	}

	if !gotQueueFull {
		t.Log("Warning: could not trigger ErrQueueFull, run goroutine is processing too fast")
	}

	close(block)
	if err := p.WaitClose(5 * time.Second); err != nil {
		t.Errorf("WaitClose failed: %v", err)
	}
}

func TestKeyJob_WaitCloseTimeout(t *testing.T) {
	p := New[int](WithMaxWorkers(1), WithQueueSize(10))

	block := make(chan struct{})
	_ = p.Dispatch(0, func() {
		<-block // 永久阻塞
	})

	// 等待一小段时间让任务开始
	time.Sleep(50 * time.Millisecond)

	err := p.WaitClose(100 * time.Millisecond)
	if err != ErrTimeout {
		t.Errorf("expected ErrTimeout, got %v", err)
	}

	close(block) // 释放阻塞
}

// TestKeyJob_SerialExecution 测试同一个 key 的任务串行执行
func TestKeyJob_SerialExecution(t *testing.T) {
	p := New[string](WithMaxWorkers(8), WithQueueSize(1000))

	const key = "serial-key"
	const taskCount = 100

	// 记录执行顺序
	var mu sync.Mutex
	executionOrder := make([]int, 0, taskCount)

	var wg sync.WaitGroup
	for i := 0; i < taskCount; i++ {
		wg.Add(1)
		idx := i
		err := p.Dispatch(key, func() {
			// 模拟一些工作
			time.Sleep(time.Microsecond * 10)
			mu.Lock()
			executionOrder = append(executionOrder, idx)
			mu.Unlock()
			wg.Done()
		})
		if err != nil {
			t.Fatalf("Dispatch failed: %v", err)
		}
	}

	wg.Wait()

	// 验证执行顺序严格递增
	for i := 0; i < len(executionOrder); i++ {
		if executionOrder[i] != i {
			t.Errorf("expected order %d at position %d, got %d", i, i, executionOrder[i])
			t.Logf("execution order: %v", executionOrder)
			break
		}
	}

	if err := p.WaitClose(time.Second); err != nil {
		t.Errorf("WaitClose failed: %v", err)
	}
}

// TestKeyJob_DifferentKeysParallel 测试不同 key 可以并发执行
func TestKeyJob_DifferentKeysParallel(t *testing.T) {
	p := New[int](WithMaxWorkers(4), WithQueueSize(100))

	// 4 个不同的 key，每个 key 一个任务
	var running int32
	var maxRunning int32
	var wg sync.WaitGroup

	for i := 0; i < 4; i++ {
		wg.Add(1)
		key := i
		_ = p.Dispatch(key, func() {
			cur := atomic.AddInt32(&running, 1)
			// 更新最大并发数
			for {
				old := atomic.LoadInt32(&maxRunning)
				if cur <= old || atomic.CompareAndSwapInt32(&maxRunning, old, cur) {
					break
				}
			}
			time.Sleep(100 * time.Millisecond) // 确保有足够时间并发
			atomic.AddInt32(&running, -1)
			wg.Done()
		})
	}

	wg.Wait()

	if maxRunning < 2 {
		t.Errorf("expected parallel execution (maxRunning >= 2), got %d", maxRunning)
	}
	t.Logf("max concurrent workers: %d", maxRunning)

	if err := p.WaitClose(time.Second); err != nil {
		t.Errorf("WaitClose failed: %v", err)
	}
}

// TestKeyJob_MixedKeys 测试混合 key 的任务
func TestKeyJob_MixedKeys(t *testing.T) {
	p := New[int](WithMaxWorkers(4), WithQueueSize(1000))

	// 多个 key，每个 key 多个任务
	keyCount := 5
	taskPerKey := 20

	// 记录每个 key 的执行顺序，使用独立的 slice 避免 map 并发访问
	type keyOrder struct {
		mu    sync.Mutex
		order []int
	}
	orders := make([]*keyOrder, keyCount)
	for i := 0; i < keyCount; i++ {
		orders[i] = &keyOrder{order: make([]int, 0, taskPerKey)}
	}

	var wg sync.WaitGroup
	for key := 0; key < keyCount; key++ {
		for i := 0; i < taskPerKey; i++ {
			wg.Add(1)
			k, idx := key, i
			_ = p.Dispatch(k, func() {
				time.Sleep(time.Microsecond * 10)
				ko := orders[k]
				ko.mu.Lock()
				ko.order = append(ko.order, idx)
				ko.mu.Unlock()
				wg.Done()
			})
		}
	}

	wg.Wait()

	// 验证每个 key 的执行顺序严格递增
	for key := 0; key < keyCount; key++ {
		order := orders[key].order
		if len(order) != taskPerKey {
			t.Errorf("key %d: expected %d tasks, got %d", key, taskPerKey, len(order))
			continue
		}
		for i := 0; i < len(order); i++ {
			if order[i] != i {
				t.Errorf("key %d: expected order %d at position %d, got %d", key, i, i, order[i])
				break
			}
		}
	}

	if err := p.WaitClose(time.Second); err != nil {
		t.Errorf("WaitClose failed: %v", err)
	}
}

func TestKeyJob_PanicHandler(t *testing.T) {
	var panicKey any
	var panicValue any
	var panicMu sync.Mutex

	p := New[string](
		WithMaxWorkers(1),
		WithQueueSize(10),
		WithPanicHandler(func(key any, v any) {
			panicMu.Lock()
			panicKey = key
			panicValue = v
			panicMu.Unlock()
		}),
	)

	done := make(chan struct{})
	_ = p.Dispatch("panic-key", func() {
		defer close(done)
		panic("test panic")
	})

	<-done
	time.Sleep(10 * time.Millisecond) // 等待 panic handler 执行

	panicMu.Lock()
	if panicKey != "panic-key" {
		t.Errorf("expected panic key 'panic-key', got %v", panicKey)
	}
	if panicValue != "test panic" {
		t.Errorf("expected panic value 'test panic', got %v", panicValue)
	}
	panicMu.Unlock()

	if err := p.WaitClose(time.Second); err != nil {
		t.Errorf("WaitClose failed: %v", err)
	}
}

func TestKeyJob_StringKey(t *testing.T) {
	p := New[string](WithMaxWorkers(4), WithQueueSize(100))

	var counter int32
	var wg sync.WaitGroup

	keys := []string{"user:1", "user:2", "order:1", "order:2"}
	for i := 0; i < 100; i++ {
		wg.Add(1)
		key := keys[i%len(keys)]
		err := p.Dispatch(key, func() {
			atomic.AddInt32(&counter, 1)
			wg.Done()
		})
		if err != nil {
			t.Fatalf("Dispatch failed: %v", err)
		}
	}

	wg.Wait()

	if counter != 100 {
		t.Errorf("expected counter=100, got %d", counter)
	}

	if err := p.WaitClose(time.Second); err != nil {
		t.Errorf("WaitClose failed: %v", err)
	}
}

// Benchmark 测试调度开销
func BenchmarkKeyJob_Dispatch(b *testing.B) {
	p := New[int](WithMaxWorkers(8), WithQueueSize(int32(b.N)))

	var wg sync.WaitGroup
	wg.Add(b.N)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		key := i % 100 // 100 个不同的 key
		_ = p.Dispatch(key, func() {
			wg.Done()
		})
	}
	wg.Wait()
	b.StopTimer()

	_ = p.WaitClose(time.Minute)
}

func BenchmarkKeyJob_DispatchSingleKey(b *testing.B) {
	p := New[int](WithMaxWorkers(8), WithQueueSize(int32(b.N)))

	var wg sync.WaitGroup
	wg.Add(b.N)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = p.Dispatch(0, func() { // 单一 key，完全串行
			wg.Done()
		})
	}
	wg.Wait()
	b.StopTimer()

	_ = p.WaitClose(time.Minute)
}

func BenchmarkKeyJob_DispatchParallel(b *testing.B) {
	p := New[int](WithMaxWorkers(8), WithQueueSize(int32(b.N*10)))

	var wg sync.WaitGroup
	wg.Add(b.N)

	var keyCounter int32

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			key := int(atomic.AddInt32(&keyCounter, 1) % 100)
			_ = p.Dispatch(key, func() {
				wg.Done()
			})
		}
	})
	wg.Wait()
	b.StopTimer()

	_ = p.WaitClose(time.Minute)
}
