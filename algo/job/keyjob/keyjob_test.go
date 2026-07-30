package keyjob

import (
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestKeyJob_BasicDispatch(t *testing.T) {
	p := New[int](WithMaxWorkers(4), WithQueueSize(100))

	var counter atomic.Int32
	var wg sync.WaitGroup

	for i := 0; i < 100; i++ {
		wg.Add(1)
		key := i % 10 // 10 个不同的 key
		err := p.Dispatch(key, func() {
			counter.Add(1)
			wg.Done()
		})
		if err != nil {
			t.Fatalf("Dispatch failed: %v", err)
		}
	}

	wg.Wait()

	if got := counter.Load(); got != 100 {
		t.Errorf("expected counter=100, got %d", got)
	}

	if err := p.WaitClose(time.Second); err != nil {
		t.Errorf("WaitClose failed: %v", err)
	}
}

func TestKeyJob_DispatchAfterClose(t *testing.T) {
	p := New[string](WithMaxWorkers(2))
	p.Close()
	p.Close() // 可重复调用

	if err := p.Dispatch("key", func() {}); !errors.Is(err, ErrPoolClosed) {
		t.Errorf("expected ErrPoolClosed, got %v", err)
	}
}

// TestKeyJob_CloseDrainsQueuedTasks 验证核心关闭契约：
// 所有 Dispatch 都先于 Close 返回时，已入队的任务一个都不能丢。
//
// 曾经的 bug：drain 进入时不先收干 taskCh 缓冲区就判定退出，而 run 的 select
// 在 ctx.Done() 与 taskCh 同时就绪时随机选边，于是"Dispatch 全部返回 nil 之后再
// Close"依然会静默丢任务。单轮命中概率低，靠多轮放大。
func TestKeyJob_CloseDrainsQueuedTasks(t *testing.T) {
	const (
		rounds       = 300
		tasksPerRun  = 8
		waitDeadline = 5 * time.Second
	)

	for i := 0; i < rounds; i++ {
		p := New[int](WithMaxWorkers(4), WithQueueSize(64))

		// 让调度器先停在 select 上，任务才会真正积在 channel 缓冲里
		runtime.Gosched()
		time.Sleep(200 * time.Microsecond)

		var ran atomic.Int32
		for j := 0; j < tasksPerRun; j++ {
			if err := p.Dispatch(j, func() { ran.Add(1) }); err != nil {
				t.Fatalf("round %d: Dispatch failed: %v", i, err)
			}
		}

		// 此处所有 Dispatch 均已返回 nil，与 Close 无并发
		if err := p.WaitClose(waitDeadline); err != nil {
			t.Fatalf("round %d: WaitClose failed: %v", i, err)
		}
		if got := ran.Load(); got != tasksPerRun {
			t.Fatalf("round %d: 已入队任务被丢弃，executed=%d want=%d", i, got, tasksPerRun)
		}
	}
}

// TestKeyJob_DispatchConcurrentWithClose 验证关闭准入屏障：
// 与 Close 竞争时，Dispatch 要么明确返回 ErrPoolClosed，要么其任务最终被执行。
func TestKeyJob_DispatchConcurrentWithClose(t *testing.T) {
	const (
		rounds      = 200
		dispatchers = 32
	)

	for round := 0; round < rounds; round++ {
		p := New[int](WithMaxWorkers(8), WithQueueSize(dispatchers))

		start := make(chan struct{})
		var callers sync.WaitGroup
		var accepted atomic.Int32
		var ran atomic.Int32

		for i := 0; i < dispatchers; i++ {
			callers.Add(1)
			go func(key int) {
				defer callers.Done()
				<-start

				err := p.Dispatch(key%4, func() { ran.Add(1) })
				switch {
				case err == nil:
					accepted.Add(1)
				case errors.Is(err, ErrPoolClosed):
				default:
					t.Errorf("round %d: Dispatch returned unexpected error: %v", round, err)
				}
			}(i)
		}

		close(start)
		runtime.Gosched()
		p.Close()
		callers.Wait()

		if err := p.WaitClose(5 * time.Second); err != nil {
			t.Fatalf("round %d: WaitClose failed: %v", round, err)
		}
		if got, want := ran.Load(), accepted.Load(); got != want {
			t.Fatalf("round %d: Dispatch 返回 nil 的任务被遗漏，executed=%d accepted=%d", round, got, want)
		}
		if got := p.TaskCount(); got != 0 {
			t.Fatalf("round %d: TaskCount = %d, want 0", round, got)
		}
	}
}

// TestKeyJob_CloseDrainsBacklog 验证 drain 会把 per-key 积压也跑完，
// 而不只是清空入口 channel。
func TestKeyJob_CloseDrainsBacklog(t *testing.T) {
	p := New[int](WithMaxWorkers(1), WithQueueSize(64))

	started := make(chan struct{})
	block := make(chan struct{})
	var ran atomic.Int32

	// 占住唯一的 worker，后续任务只能在 key 队列里排队
	if err := p.Dispatch(0, func() {
		close(started)
		<-block
		ran.Add(1)
	}); err != nil {
		t.Fatalf("Dispatch failed: %v", err)
	}
	<-started

	const backlog = 20
	for i := 0; i < backlog; i++ {
		if err := p.Dispatch(0, func() { ran.Add(1) }); err != nil {
			t.Fatalf("Dispatch failed: %v", err)
		}
	}

	p.Close()
	close(block)

	if err := p.WaitClose(5 * time.Second); err != nil {
		t.Fatalf("WaitClose failed: %v", err)
	}
	if got := ran.Load(); got != backlog+1 {
		t.Errorf("drain 未跑完积压任务，executed=%d want=%d", got, backlog+1)
	}
}

// TestKeyJob_DispatchQueueFull 验证入口队列满时 Dispatch 立即失败而不是阻塞。
//
// 直接构造 KeyJob 而不经 New：调度器一旦运行就会不停地把 taskCh 搬进 per-key 队列，
// 从外部很难稳定地把缓冲区打满，用 New 写出来的只能是概率性测试。
func TestKeyJob_DispatchQueueFull(t *testing.T) {
	const capacity = 4
	p := &KeyJob[int]{taskCh: make(chan *task[int], capacity)}

	for i := 0; i < capacity; i++ {
		if err := p.Dispatch(i, func() {}); err != nil {
			t.Fatalf("Dispatch #%d failed: %v", i, err)
		}
	}

	done := make(chan error, 1)
	go func() { done <- p.Dispatch(capacity, func() {}) }()

	select {
	case err := <-done:
		if !errors.Is(err, ErrQueueFull) {
			t.Errorf("expected ErrQueueFull, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Dispatch 在队列满时阻塞了，应当立即返回 ErrQueueFull")
	}

	if got := p.TaskCount(); got != capacity {
		t.Errorf("TaskCount = %d, want %d（失败的 Dispatch 不应计数）", got, capacity)
	}
}

func TestKeyJob_WaitCloseTimeout(t *testing.T) {
	p := New[int](WithMaxWorkers(1), WithQueueSize(10))

	started := make(chan struct{})
	block := make(chan struct{})
	_ = p.Dispatch(0, func() {
		close(started)
		<-block
	})
	<-started

	if err := p.WaitClose(50 * time.Millisecond); !errors.Is(err, ErrTimeout) {
		t.Errorf("expected ErrTimeout, got %v", err)
	}
	// 超时后重复 WaitClose 仍应超时，且不会因为等待者被消费掉而误报 nil
	if err := p.WaitClose(50 * time.Millisecond); !errors.Is(err, ErrTimeout) {
		t.Errorf("second WaitClose: expected ErrTimeout, got %v", err)
	}

	close(block)
	if err := p.WaitClose(5 * time.Second); err != nil {
		t.Errorf("WaitClose after unblock failed: %v", err)
	}
}

func TestKeyJob_WaitCloseAlreadySettledWithZeroTimeout(t *testing.T) {
	p := New[int]()
	if err := p.WaitClose(time.Second); err != nil {
		t.Fatalf("initial WaitClose failed: %v", err)
	}

	for i := 0; i < 100; i++ {
		if err := p.WaitClose(0); err != nil {
			t.Fatalf("settled pool returned error with zero timeout: %v", err)
		}
	}
}

// TestKeyJob_WaitCloseTimeoutDoesNotLeaveWaiters 验证超时只让调用方返回，
// 不会为每次调用额外留下一个等待 runDone 的 goroutine。
func TestKeyJob_WaitCloseTimeoutDoesNotLeaveWaiters(t *testing.T) {
	p := New[int](WithMaxWorkers(1), WithQueueSize(1))

	started := make(chan struct{})
	block := make(chan struct{})
	if err := p.Dispatch(0, func() {
		close(started)
		<-block
	}); err != nil {
		t.Fatalf("Dispatch failed: %v", err)
	}
	<-started

	before := runtime.NumGoroutine()
	const attempts = 20
	for i := 0; i < attempts; i++ {
		if err := p.WaitClose(time.Millisecond); !errors.Is(err, ErrTimeout) {
			close(block)
			t.Fatalf("WaitClose #%d: expected ErrTimeout, got %v", i, err)
		}
	}

	runtime.Gosched()
	after := runtime.NumGoroutine()
	if after > before+3 {
		close(block)
		t.Fatalf("WaitClose 超时残留等待者：before=%d after=%d", before, after)
	}

	close(block)
	if err := p.WaitClose(5 * time.Second); err != nil {
		t.Fatalf("WaitClose after unblock failed: %v", err)
	}
}

// TestKeyJob_SerialExecution 测试同一个 key 的任务串行执行且保持 FIFO
func TestKeyJob_SerialExecution(t *testing.T) {
	p := New[string](WithMaxWorkers(8), WithQueueSize(1000))

	const key = "serial-key"
	const taskCount = 100

	var mu sync.Mutex
	executionOrder := make([]int, 0, taskCount)

	var inFlight atomic.Int32
	var overlapped atomic.Bool

	var wg sync.WaitGroup
	for i := 0; i < taskCount; i++ {
		wg.Add(1)
		idx := i
		err := p.Dispatch(key, func() {
			if inFlight.Add(1) > 1 {
				overlapped.Store(true)
			}
			mu.Lock()
			executionOrder = append(executionOrder, idx)
			mu.Unlock()
			inFlight.Add(-1)
			wg.Done()
		})
		if err != nil {
			t.Fatalf("Dispatch failed: %v", err)
		}
	}

	wg.Wait()

	if overlapped.Load() {
		t.Error("同一 key 的任务发生了重叠执行")
	}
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

// TestKeyJob_MaxWorkers 验证不同 key 能并发，且并发数不超过 MaxWorkers
func TestKeyJob_MaxWorkers(t *testing.T) {
	const maxWorkers = 4
	const keys = 16

	p := New[int](WithMaxWorkers(maxWorkers), WithQueueSize(100))

	var running atomic.Int32
	var peak atomic.Int32
	var exceeded atomic.Bool

	release := make(chan struct{})
	var wg sync.WaitGroup

	for i := 0; i < keys; i++ {
		wg.Add(1)
		_ = p.Dispatch(i, func() {
			cur := running.Add(1)
			if cur > maxWorkers {
				exceeded.Store(true)
			}
			for {
				old := peak.Load()
				if cur <= old || peak.CompareAndSwap(old, cur) {
					break
				}
			}
			<-release
			running.Add(-1)
			wg.Done()
		})
	}

	// 等到 worker 额度被占满，再一次性放行
	deadline := time.Now().Add(5 * time.Second)
	for running.Load() < maxWorkers && time.Now().Before(deadline) {
		runtime.Gosched()
	}
	if got := running.Load(); got != maxWorkers {
		t.Errorf("并发未达到 MaxWorkers，running=%d want=%d", got, maxWorkers)
	}
	close(release)
	wg.Wait()

	if exceeded.Load() {
		t.Errorf("并发超过 MaxWorkers，peak=%d", peak.Load())
	}

	if err := p.WaitClose(5 * time.Second); err != nil {
		t.Errorf("WaitClose failed: %v", err)
	}
}

// TestKeyJob_MixedKeys 多 key 交错派发时，各 key 内部仍分别保持 FIFO
func TestKeyJob_MixedKeys(t *testing.T) {
	p := New[int](WithMaxWorkers(4), WithQueueSize(1000))

	const keyCount = 5
	const taskPerKey = 20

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
			if err := p.Dispatch(k, func() {
				ko := orders[k]
				ko.mu.Lock()
				ko.order = append(ko.order, idx)
				ko.mu.Unlock()
				wg.Done()
			}); err != nil {
				t.Fatalf("Dispatch failed: %v", err)
			}
		}
	}

	wg.Wait()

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

// TestKeyJob_PanicHandler 验证 panic 被交给 handler，且同 key 的后续任务照常执行
func TestKeyJob_PanicHandler(t *testing.T) {
	type panicRecord struct {
		key   any
		value any
	}
	panics := make(chan panicRecord, 1)

	p := New[string](
		WithMaxWorkers(1),
		WithQueueSize(10),
		WithPanicHandler(func(key any, v any) {
			panics <- panicRecord{key: key, value: v}
		}),
	)

	next := make(chan struct{})
	_ = p.Dispatch("panic-key", func() { panic("test panic") })
	_ = p.Dispatch("panic-key", func() { close(next) })

	select {
	case rec := <-panics:
		if rec.key != "panic-key" {
			t.Errorf("expected panic key 'panic-key', got %v", rec.key)
		}
		if rec.value != "test panic" {
			t.Errorf("expected panic value 'test panic', got %v", rec.value)
		}
	case <-time.After(time.Second):
		t.Fatal("panic handler 未被调用")
	}

	select {
	case <-next:
	case <-time.After(time.Second):
		t.Fatal("panic 之后同 key 的任务未继续执行")
	}

	if err := p.WaitClose(time.Second); err != nil {
		t.Errorf("WaitClose failed: %v", err)
	}
}

// TestKeyJob_PanicSilentRecovery 未设置 handler 时 panic 被静默恢复，不拖垮进程和后续任务
func TestKeyJob_PanicSilentRecovery(t *testing.T) {
	p := New[string](WithMaxWorkers(1), WithQueueSize(10))

	next := make(chan struct{})
	_ = p.Dispatch("k", func() { panic("silent") })
	_ = p.Dispatch("k", func() { close(next) })

	select {
	case <-next:
	case <-time.After(time.Second):
		t.Fatal("静默恢复后任务未继续执行")
	}

	if err := p.WaitClose(time.Second); err != nil {
		t.Errorf("WaitClose failed: %v", err)
	}
}

// TestKeyJob_OptionNormalization 非法配置必须被修正而不是 panic
func TestKeyJob_OptionNormalization(t *testing.T) {
	p := New[int](WithMaxWorkers(0), WithQueueSize(-1))
	defer func() { _ = p.WaitClose(time.Second) }()

	if p.config.maxWorkers != 1 {
		t.Errorf("maxWorkers = %d, want 1", p.config.maxWorkers)
	}
	if p.config.queueSize != 0 {
		t.Errorf("queueSize = %d, want 0", p.config.queueSize)
	}
	if got := cap(p.doneCh); got != 1 {
		t.Errorf("cap(doneCh) = %d, want 1", got)
	}
}

// TestKeyJob_NoGoroutineLeak 关闭后不残留调度器 / 等待者 goroutine
func TestKeyJob_NoGoroutineLeak(t *testing.T) {
	before := runtime.NumGoroutine()

	for i := 0; i < 20; i++ {
		p := New[int](WithMaxWorkers(2), WithQueueSize(16))
		var wg sync.WaitGroup
		for j := 0; j < 8; j++ {
			wg.Add(1)
			if err := p.Dispatch(j%3, wg.Done); err != nil {
				t.Fatalf("Dispatch failed: %v", err)
			}
		}
		wg.Wait()
		if err := p.WaitClose(5 * time.Second); err != nil {
			t.Fatalf("WaitClose failed: %v", err)
		}
	}

	// 给刚结束的调度器和 worker 一点时间完成 goroutine 注销
	deadline := time.Now().Add(2 * time.Second)
	var after int
	for time.Now().Before(deadline) {
		runtime.Gosched()
		after = runtime.NumGoroutine()
		if after <= before+2 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Errorf("goroutine 泄漏：before=%d after=%d", before, after)
}

// Benchmark 测试调度开销
func BenchmarkKeyJob_Dispatch(b *testing.B) {
	benchmarkDispatch(b, 100)
}

func BenchmarkKeyJob_DispatchSingleKey(b *testing.B) {
	benchmarkDispatch(b, 1)
}

func benchmarkDispatch(b *testing.B, keys int) {
	p := New[int](WithMaxWorkers(8), WithQueueSize(1<<16))
	var wg sync.WaitGroup

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; b.Loop(); i++ {
		wg.Add(1)
		// 队列满时让出 CPU 重试：稳态吞吐受调度器消费速度限制，这是真实形状
		for errors.Is(p.Dispatch(i%keys, wg.Done), ErrQueueFull) {
			runtime.Gosched()
		}
	}
	wg.Wait()
	b.StopTimer()

	_ = p.WaitClose(time.Minute)
}

func BenchmarkKeyJob_DispatchParallel(b *testing.B) {
	p := New[int](WithMaxWorkers(8), WithQueueSize(1<<16))
	var wg sync.WaitGroup
	var keyCounter atomic.Int32

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			key := int(keyCounter.Add(1) % 100)
			wg.Add(1)
			for errors.Is(p.Dispatch(key, wg.Done), ErrQueueFull) {
				runtime.Gosched()
			}
		}
	})
	wg.Wait()
	b.StopTimer()

	_ = p.WaitClose(time.Minute)
}
