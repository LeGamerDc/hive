package last

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const waitTimeout = 5 * time.Second

// waitClosed 等待 ch 关闭，超时即失败
func waitClosed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(waitTimeout):
		t.Fatalf("%s：超时未发生", what)
	}
}

// =============================================================================
// Last 测试
// =============================================================================

func TestLast_BasicExecution(t *testing.T) {
	l := New()

	executed := make(chan struct{})
	l.Do(func() { close(executed) })

	waitClosed(t, executed, "任务未执行")
}

// TestLast_ZeroValueUsable 文档承诺零值可用（等价于不带 Option 的 New）
func TestLast_ZeroValueUsable(t *testing.T) {
	var l Last

	executed := make(chan struct{})
	l.Do(func() { close(executed) })

	waitClosed(t, executed, "零值 Last 未执行任务")
}

// TestLast_LastSubmissionAlwaysRuns 确定性验证核心契约：
// 中间提交可以被丢弃，但最后一次提交必被执行，且总执行次数远小于提交次数。
//
// 用一个卡住的首任务把 worker 占死，期间提交的 N-1 个任务全部落在同一个槽位上互相覆盖；
// 放行后只可能再跑最后一个。因此执行次数恒为 2，无需依赖 sleep 猜时序。
func TestLast_LastSubmissionAlwaysRuns(t *testing.T) {
	l := New()

	firstStarted := make(chan struct{})
	release := make(chan struct{})
	var executed atomic.Int32
	var lastValue atomic.Int32

	l.Do(func() {
		executed.Add(1)
		close(firstStarted)
		<-release
	})
	waitClosed(t, firstStarted, "首个任务未开始执行")

	const submissions = 100
	done := make(chan struct{})
	for i := 1; i <= submissions; i++ {
		idx := int32(i)
		l.Do(func() {
			executed.Add(1)
			lastValue.Store(idx)
			if idx == submissions {
				close(done)
			}
		})
	}

	close(release)
	waitClosed(t, done, "最后一次提交未被执行")

	if got := executed.Load(); got != 2 {
		t.Errorf("期望恰好执行 2 次（首个 + 最后一个），实际 %d 次", got)
	}
	if got := lastValue.Load(); got != submissions {
		t.Errorf("最后执行的任务应为 #%d，实际为 #%d", submissions, got)
	}
}

// TestLast_NoOverlap 无论并发提交多密集，任务都不能重叠执行（worker 恒为 1 个）
func TestLast_NoOverlap(t *testing.T) {
	l := New()

	var inFlight atomic.Int32
	var overlapped atomic.Bool
	var executed atomic.Int32

	const goroutines = 10
	const perGoroutine = 100

	var submitters sync.WaitGroup
	for range goroutines {
		submitters.Add(1)
		go func() {
			defer submitters.Done()
			for range perGoroutine {
				l.Do(func() {
					if inFlight.Add(1) > 1 {
						overlapped.Store(true)
					}
					executed.Add(1)
					inFlight.Add(-1)
				})
			}
		}()
	}
	submitters.Wait()

	// 最后一次提交必被执行，用一个哨兵任务确认队列已排空
	drained := make(chan struct{})
	l.Do(func() { close(drained) })
	waitClosed(t, drained, "哨兵任务未执行")

	if overlapped.Load() {
		t.Error("任务发生了重叠执行，Last 的并发度必须恒为 1")
	}
	total := int32(goroutines * perGoroutine)
	if got := executed.Load(); got >= total {
		t.Errorf("期望任务被去重，但执行了 %d 次（共提交 %d 次）", got, total)
	} else {
		t.Logf("%d 个并发提交去重后执行了 %d 次", total, got)
	}
}

// TestLast_WorkerExitsWhenIdle 文档承诺「空闲的 Last 不占 goroutine」，
// 且 worker 退出后下一次 Do 能重新把它拉起来。
func TestLast_WorkerExitsWhenIdle(t *testing.T) {
	l := New()

	before := runtime.NumGoroutine()

	for range 5 {
		executed := make(chan struct{})
		l.Do(func() { close(executed) })
		waitClosed(t, executed, "任务未执行")
	}

	// 任务返回与 worker 退出之间有一小段窗口，轮询等它落地
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		l.mu.Lock()
		running := l.worker
		l.mu.Unlock()
		if !running && runtime.NumGoroutine() <= before {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}

	l.mu.Lock()
	running := l.worker
	l.mu.Unlock()
	t.Errorf("空闲后 worker 未退出：worker=%v goroutines before=%d after=%d",
		running, before, runtime.NumGoroutine())
}

// TestLast_NilFunction nil 任务被忽略，且不会清空已有的待执行任务
func TestLast_NilFunction(t *testing.T) {
	l := New()

	l.Do(nil) // 不应 panic

	firstStarted := make(chan struct{})
	release := make(chan struct{})
	l.Do(func() {
		close(firstStarted)
		<-release
	})
	waitClosed(t, firstStarted, "首个任务未开始执行")

	pending := make(chan struct{})
	l.Do(func() { close(pending) })
	l.Do(nil) // 不得把上面这个待执行任务顶掉

	close(release)
	waitClosed(t, pending, "Do(nil) 清空了待执行任务")
}

// TestLast_PanicRecovery panic 交给 handler，且同一个 worker 继续处理已排队的下一个任务
func TestLast_PanicRecovery(t *testing.T) {
	panics := make(chan any, 1)
	l := New(WithPanicHandler(func(r any) { panics <- r }))

	firstStarted := make(chan struct{})
	release := make(chan struct{})
	l.Do(func() {
		close(firstStarted)
		<-release
		panic("test panic")
	})
	waitClosed(t, firstStarted, "首个任务未开始执行")

	// 在 panic 发生前就排好队，确保验证的是「同一个 worker 继续跑」而非「重新拉起」
	next := make(chan struct{})
	l.Do(func() { close(next) })
	close(release)

	select {
	case r := <-panics:
		if r != "test panic" {
			t.Errorf("期望 panic 值为 'test panic'，实际为 %v", r)
		}
	case <-time.After(waitTimeout):
		t.Fatal("panic handler 未被调用")
	}
	waitClosed(t, next, "panic 后已排队的任务未继续执行")
}

// TestLast_PanicSilentRecovery 未设置 handler 时 panic 被静默恢复，worker 不死
func TestLast_PanicSilentRecovery(t *testing.T) {
	l := New()

	firstStarted := make(chan struct{})
	release := make(chan struct{})
	l.Do(func() {
		close(firstStarted)
		<-release
		panic("silent panic")
	})
	waitClosed(t, firstStarted, "首个任务未开始执行")

	next := make(chan struct{})
	l.Do(func() { close(next) })
	close(release)

	waitClosed(t, next, "静默恢复后任务未继续执行")
}

// =============================================================================
// VipLast 测试
// =============================================================================

func TestVipLast_BasicExecution(t *testing.T) {
	l := NewVip()

	normalDone := make(chan struct{})
	l.Do(func() { close(normalDone) })
	waitClosed(t, normalDone, "normal 任务未执行")

	vipDone := make(chan struct{})
	l.DoVip(func() { close(vipDone) })
	waitClosed(t, vipDone, "vip 任务未执行")
}

// TestVipLast_ZeroValueUsable 文档承诺零值可用
func TestVipLast_ZeroValueUsable(t *testing.T) {
	var l VipLast

	executed := make(chan struct{})
	l.DoVip(func() { close(executed) })

	waitClosed(t, executed, "零值 VipLast 未执行任务")
}

// TestVipLast_VipDropsPendingNormal DoVip 顶掉待执行的 normal 任务
func TestVipLast_VipDropsPendingNormal(t *testing.T) {
	l := NewVip()

	firstStarted := make(chan struct{})
	release := make(chan struct{})
	l.Do(func() {
		close(firstStarted)
		<-release
	})
	waitClosed(t, firstStarted, "首个任务未开始执行")

	var normalExecuted atomic.Bool
	l.Do(func() { normalExecuted.Store(true) })

	vipDone := make(chan struct{})
	l.DoVip(func() { close(vipDone) })

	close(release)
	waitClosed(t, vipDone, "VIP 任务未执行")

	// vip 之后队列已空，此时补一个哨兵确认没有残留的 normal 任务
	drained := make(chan struct{})
	l.Do(func() { close(drained) })
	waitClosed(t, drained, "哨兵任务未执行")

	if normalExecuted.Load() {
		t.Error("待执行的 normal 任务应被 DoVip 顶掉")
	}
}

// TestVipLast_NormalDoesNotTouchVip Do 只覆盖 normal 槽，不影响 vip 槽
func TestVipLast_NormalDoesNotTouchVip(t *testing.T) {
	l := NewVip()

	firstStarted := make(chan struct{})
	release := make(chan struct{})
	l.Do(func() {
		close(firstStarted)
		<-release
	})
	waitClosed(t, firstStarted, "首个任务未开始执行")

	var vipExecuted atomic.Bool
	l.DoVip(func() { vipExecuted.Store(true) })

	normalDone := make(chan struct{})
	l.Do(func() { close(normalDone) })

	close(release)
	waitClosed(t, normalDone, "normal 任务未执行")

	if !vipExecuted.Load() {
		t.Error("vip 任务不应被后续的 Do 影响")
	}
}

// TestVipLast_VipPriority vip 槽优先于 normal 槽出队
func TestVipLast_VipPriority(t *testing.T) {
	l := NewVip()

	var mu sync.Mutex
	var order []string
	record := func(s string) {
		mu.Lock()
		order = append(order, s)
		mu.Unlock()
	}

	firstStarted := make(chan struct{})
	release := make(chan struct{})
	l.Do(func() {
		close(firstStarted)
		<-release
		record("first")
	})
	waitClosed(t, firstStarted, "首个任务未开始执行")

	// 三次提交都发生在 worker 被卡住期间，顺序完全确定：
	// normal 被 vip 顶掉，vip 先跑，随后的 normal2 排在其后
	l.Do(func() { record("normal") })
	l.DoVip(func() { record("vip") })

	done := make(chan struct{})
	l.Do(func() {
		record("normal2")
		close(done)
	})

	close(release)
	waitClosed(t, done, "任务执行超时")

	mu.Lock()
	defer mu.Unlock()
	expected := []string{"first", "vip", "normal2"}
	if len(order) != len(expected) {
		t.Fatalf("执行顺序不正确，期望 %v，实际 %v", expected, order)
	}
	for i, v := range expected {
		if order[i] != v {
			t.Fatalf("执行顺序不正确，期望 %v，实际 %v", expected, order)
		}
	}
}

// TestVipLast_NilFunction nil 任务被忽略：Do(nil) 不清 normal，DoVip(nil) 既不清 vip 也不清 normal
func TestVipLast_NilFunction(t *testing.T) {
	l := NewVip()

	l.Do(nil)
	l.DoVip(nil) // 不应 panic

	firstStarted := make(chan struct{})
	release := make(chan struct{})
	l.Do(func() {
		close(firstStarted)
		<-release
	})
	waitClosed(t, firstStarted, "首个任务未开始执行")

	pending := make(chan struct{})
	l.Do(func() { close(pending) })
	l.DoVip(nil) // 不得顶掉 normal 槽
	l.Do(nil)

	close(release)
	waitClosed(t, pending, "nil 提交清空了待执行的 normal 任务")
}

// TestVipLast_PanicRecovery vip 任务 panic 后 worker 继续处理已排队的 normal 任务
func TestVipLast_PanicRecovery(t *testing.T) {
	panics := make(chan any, 1)
	l := NewVip(WithPanicHandler(func(r any) { panics <- r }))

	firstStarted := make(chan struct{})
	release := make(chan struct{})
	l.DoVip(func() {
		close(firstStarted)
		<-release
		panic("vip panic")
	})
	waitClosed(t, firstStarted, "vip 任务未开始执行")

	next := make(chan struct{})
	l.Do(func() { close(next) })
	close(release)

	select {
	case r := <-panics:
		if r != "vip panic" {
			t.Errorf("期望 panic 值为 'vip panic'，实际为 %v", r)
		}
	case <-time.After(waitTimeout):
		t.Fatal("panic handler 未被调用")
	}
	waitClosed(t, next, "panic 后已排队的任务未继续执行")
}

// TestVipLast_NoOverlap 并发混合提交下任务不重叠，且最后仍能排空
func TestVipLast_NoOverlap(t *testing.T) {
	l := NewVip()

	var inFlight atomic.Int32
	var overlapped atomic.Bool
	var executed atomic.Int32

	const goroutines = 10
	const perGoroutine = 100

	run := func() {
		if inFlight.Add(1) > 1 {
			overlapped.Store(true)
		}
		executed.Add(1)
		inFlight.Add(-1)
	}

	var submitters sync.WaitGroup
	for i := range goroutines {
		submitters.Add(1)
		go func(idx int) {
			defer submitters.Done()
			for range perGoroutine {
				if idx%2 == 0 {
					l.Do(run)
				} else {
					l.DoVip(run)
				}
			}
		}(i)
	}
	submitters.Wait()

	drained := make(chan struct{})
	l.DoVip(func() { close(drained) })
	waitClosed(t, drained, "哨兵任务未执行")

	if overlapped.Load() {
		t.Error("任务发生了重叠执行，VipLast 的并发度必须恒为 1")
	}
	total := int32(goroutines * perGoroutine)
	if got := executed.Load(); got >= total {
		t.Errorf("期望任务被去重，但执行了 %d 次（共提交 %d 次）", got, total)
	} else {
		t.Logf("%d 个并发提交去重后执行了 %d 次", total, got)
	}
}

// =============================================================================
// Benchmark
// =============================================================================

func BenchmarkLast_Do(b *testing.B) {
	l := New()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		l.Do(func() {})
	}
}

func BenchmarkVipLast_Do(b *testing.B) {
	l := NewVip()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		l.Do(func() {})
	}
}

func BenchmarkVipLast_DoVip(b *testing.B) {
	l := NewVip()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		l.DoVip(func() {})
	}
}
