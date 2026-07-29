package last

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// =============================================================================
// Last 测试
// =============================================================================

func TestLast_BasicExecution(t *testing.T) {
	l := New()

	executed := make(chan struct{})
	l.Do(func() {
		close(executed)
	})

	select {
	case <-executed:
		// 成功
	case <-time.After(time.Second):
		t.Fatal("任务未执行")
	}
}

func TestLast_Deduplication(t *testing.T) {
	l := New()

	var lastValue atomic.Int32
	var executionCount atomic.Int32
	done := make(chan struct{})

	// 快速提交多个任务
	for i := 0; i < 100; i++ {
		idx := int32(i)
		l.Do(func() {
			executionCount.Add(1)
			lastValue.Store(idx)
			time.Sleep(10 * time.Millisecond)
			if idx == 99 {
				close(done)
			}
		})
	}

	select {
	case <-done:
		// 成功
	case <-time.After(5 * time.Second):
		t.Fatal("任务执行超时")
	}

	// 等待所有任务完成
	time.Sleep(50 * time.Millisecond)

	count := executionCount.Load()
	if count >= 100 {
		t.Errorf("期望任务被去重，但执行了 %d 次", count)
	}
	t.Logf("100 个任务去重后执行了 %d 次", count)
}

func TestLast_SerialExecution(t *testing.T) {
	l := New()

	var running atomic.Int32
	var maxConcurrent atomic.Int32
	var wg sync.WaitGroup

	for i := 0; i < 10; i++ {
		wg.Add(1)
		l.Do(func() {
			defer wg.Done()
			current := running.Add(1)
			// 记录最大并发数
			for {
				old := maxConcurrent.Load()
				if current <= old || maxConcurrent.CompareAndSwap(old, current) {
					break
				}
			}
			time.Sleep(5 * time.Millisecond)
			running.Add(-1)
		})
	}

	// 等待足够的时间让任务执行
	time.Sleep(200 * time.Millisecond)

	if max := maxConcurrent.Load(); max > 1 {
		t.Errorf("期望串行执行，但最大并发数为 %d", max)
	}
}

func TestLast_NilFunction(t *testing.T) {
	l := New()

	// 不应该 panic
	l.Do(nil)

	executed := make(chan struct{})
	l.Do(func() {
		close(executed)
	})

	select {
	case <-executed:
		// 成功
	case <-time.After(time.Second):
		t.Fatal("任务未执行")
	}
}

func TestLast_PanicRecovery(t *testing.T) {
	var panicValue atomic.Value
	l := New(WithPanicHandler(func(r any) {
		panicValue.Store(r)
	}))

	done := make(chan struct{})

	// 第一个任务 panic
	l.Do(func() {
		panic("test panic")
	})

	// 等待 panic 处理
	time.Sleep(50 * time.Millisecond)

	// 第二个任务应该正常执行
	l.Do(func() {
		close(done)
	})

	select {
	case <-done:
		// 成功
	case <-time.After(time.Second):
		t.Fatal("panic 后任务未继续执行")
	}

	if v := panicValue.Load(); v != "test panic" {
		t.Errorf("期望 panic 值为 'test panic'，实际为 %v", v)
	}
}

func TestLast_PanicSilentRecovery(t *testing.T) {
	l := New() // 无 panic handler

	done := make(chan struct{})

	// 第一个任务 panic
	l.Do(func() {
		panic("silent panic")
	})

	// 等待 panic 处理
	time.Sleep(50 * time.Millisecond)

	// 第二个任务应该正常执行
	l.Do(func() {
		close(done)
	})

	select {
	case <-done:
		// 成功
	case <-time.After(time.Second):
		t.Fatal("静默恢复后任务未继续执行")
	}
}

func TestLast_ConcurrentDo(t *testing.T) {
	l := New()

	var executionCount atomic.Int32
	var wg sync.WaitGroup

	// 多个 goroutine 并发调用 Do
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				l.Do(func() {
					executionCount.Add(1)
					time.Sleep(time.Millisecond)
				})
			}
		}()
	}

	wg.Wait()
	// 等待任务执行完成
	time.Sleep(200 * time.Millisecond)

	count := executionCount.Load()
	if count >= 1000 {
		t.Errorf("期望任务被去重，但执行了 %d 次（共提交 1000 次）", count)
	}
	t.Logf("1000 个并发任务去重后执行了 %d 次", count)
}

// =============================================================================
// VipLast 测试
// =============================================================================

func TestVipLast_BasicExecution(t *testing.T) {
	l := NewVip()

	executed := make(chan struct{})
	l.Do(func() {
		close(executed)
	})

	select {
	case <-executed:
		// 成功
	case <-time.After(time.Second):
		t.Fatal("任务未执行")
	}
}

func TestVipLast_VipBasicExecution(t *testing.T) {
	l := NewVip()

	executed := make(chan struct{})
	l.DoVip(func() {
		close(executed)
	})

	select {
	case <-executed:
		// 成功
	case <-time.After(time.Second):
		t.Fatal("VIP 任务未执行")
	}
}

func TestVipLast_VipOverridesAll(t *testing.T) {
	l := NewVip()

	var normalExecuted atomic.Bool
	var vipExecuted atomic.Bool
	done := make(chan struct{})

	// 提交一个阻塞任务
	l.Do(func() {
		time.Sleep(50 * time.Millisecond)
	})

	// 提交普通任务
	l.Do(func() {
		normalExecuted.Store(true)
	})

	// 提交 VIP 任务，应该覆盖普通任务
	l.DoVip(func() {
		vipExecuted.Store(true)
		close(done)
	})

	select {
	case <-done:
		// 成功
	case <-time.After(time.Second):
		t.Fatal("任务执行超时")
	}

	// 等待所有任务完成
	time.Sleep(100 * time.Millisecond)

	if normalExecuted.Load() {
		t.Error("普通任务不应该被执行（应被 VIP 覆盖）")
	}
	if !vipExecuted.Load() {
		t.Error("VIP 任务应该被执行")
	}
}

func TestVipLast_NormalOnlyOverridesNormal(t *testing.T) {
	l := NewVip()

	var vipExecuted atomic.Bool
	var normalExecuted atomic.Bool
	done := make(chan struct{})

	// 提交一个阻塞任务
	l.Do(func() {
		time.Sleep(50 * time.Millisecond)
	})

	// 提交 VIP 任务
	l.DoVip(func() {
		vipExecuted.Store(true)
	})

	// 提交普通任务，不应该覆盖 VIP
	l.Do(func() {
		normalExecuted.Store(true)
		close(done)
	})

	select {
	case <-done:
		// 成功
	case <-time.After(time.Second):
		t.Fatal("任务执行超时")
	}

	// 等待所有任务完成
	time.Sleep(100 * time.Millisecond)

	if !vipExecuted.Load() {
		t.Error("VIP 任务应该被执行")
	}
	if !normalExecuted.Load() {
		t.Error("普通任务应该被执行（在 VIP 之后）")
	}
}

func TestVipLast_VipPriority(t *testing.T) {
	l := NewVip()

	var order []string
	var mu sync.Mutex
	done := make(chan struct{})
	firstStarted := make(chan struct{})

	// 提交一个阻塞任务，确保它开始执行
	l.Do(func() {
		close(firstStarted) // 通知已开始执行
		time.Sleep(50 * time.Millisecond)
		mu.Lock()
		order = append(order, "first")
		mu.Unlock()
	})

	// 等待第一个任务开始执行
	<-firstStarted

	// 提交普通任务
	l.Do(func() {
		mu.Lock()
		order = append(order, "normal")
		mu.Unlock()
	})

	// 提交 VIP 任务
	l.DoVip(func() {
		mu.Lock()
		order = append(order, "vip")
		mu.Unlock()
	})

	// 再提交普通任务
	l.Do(func() {
		mu.Lock()
		order = append(order, "normal2")
		mu.Unlock()
		close(done)
	})

	select {
	case <-done:
		// 成功
	case <-time.After(time.Second):
		t.Fatal("任务执行超时")
	}

	// 等待所有任务完成
	time.Sleep(100 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()

	// 预期顺序：first, vip, normal2（中间的 normal 被 vip 覆盖）
	expected := []string{"first", "vip", "normal2"}
	if len(order) != len(expected) {
		t.Errorf("执行顺序不正确，期望 %v，实际 %v", expected, order)
		return
	}
	for i, v := range expected {
		if order[i] != v {
			t.Errorf("执行顺序不正确，期望 %v，实际 %v", expected, order)
			break
		}
	}
}

func TestVipLast_NilFunction(t *testing.T) {
	l := NewVip()

	// 不应该 panic
	l.Do(nil)
	l.DoVip(nil)

	executed := make(chan struct{})
	l.Do(func() {
		close(executed)
	})

	select {
	case <-executed:
		// 成功
	case <-time.After(time.Second):
		t.Fatal("任务未执行")
	}
}

func TestVipLast_PanicRecovery(t *testing.T) {
	var panicValue atomic.Value
	l := NewVip(WithPanicHandler(func(r any) {
		panicValue.Store(r)
	}))

	done := make(chan struct{})

	// VIP 任务 panic
	l.DoVip(func() {
		panic("vip panic")
	})

	// 等待 panic 处理
	time.Sleep(50 * time.Millisecond)

	// 普通任务应该正常执行
	l.Do(func() {
		close(done)
	})

	select {
	case <-done:
		// 成功
	case <-time.After(time.Second):
		t.Fatal("panic 后任务未继续执行")
	}

	if v := panicValue.Load(); v != "vip panic" {
		t.Errorf("期望 panic 值为 'vip panic'，实际为 %v", v)
	}
}

func TestVipLast_ConcurrentDo(t *testing.T) {
	l := NewVip()

	var executionCount atomic.Int32
	var wg sync.WaitGroup

	// 多个 goroutine 并发调用 Do 和 DoVip
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				if idx%2 == 0 {
					l.Do(func() {
						executionCount.Add(1)
						time.Sleep(time.Millisecond)
					})
				} else {
					l.DoVip(func() {
						executionCount.Add(1)
						time.Sleep(time.Millisecond)
					})
				}
			}
		}(i)
	}

	wg.Wait()
	// 等待任务执行完成
	time.Sleep(500 * time.Millisecond)

	count := executionCount.Load()
	if count >= 1000 {
		t.Errorf("期望任务被去重，但执行了 %d 次（共提交 1000 次）", count)
	}
	t.Logf("1000 个并发任务去重后执行了 %d 次", count)
}

// =============================================================================
// Benchmark
// =============================================================================

func BenchmarkLast_Do(b *testing.B) {
	l := New()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		l.Do(func() {})
	}
}

func BenchmarkVipLast_Do(b *testing.B) {
	l := NewVip()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		l.Do(func() {})
	}
}

func BenchmarkVipLast_DoVip(b *testing.B) {
	l := NewVip()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		l.DoVip(func() {})
	}
}
