package ch

import (
	"context"
	"sync"
	"testing"
	"time"
)

// ============================================================================
// CheckChanClose 测试
// ============================================================================

func TestCheckChanClose_EmptyInput(t *testing.T) {
	n := CheckChanClose()
	if n != 0 {
		t.Errorf("CheckChanClose() = %d, want 0", n)
	}
}

func TestCheckChanClose_NilChannel(t *testing.T) {
	n := CheckChanClose(nil, nil)
	if n != 0 {
		t.Errorf("CheckChanClose(nil, nil) = %d, want 0", n)
	}
}

func TestCheckChanClose_AllOpen(t *testing.T) {
	ch1 := make(chan struct{})
	ch2 := make(chan struct{})
	n := CheckChanClose(ch1, ch2)
	if n != 0 {
		t.Errorf("CheckChanClose(open, open) = %d, want 0", n)
	}
}

func TestCheckChanClose_AllClosed(t *testing.T) {
	ch1 := make(chan struct{})
	ch2 := make(chan struct{})
	close(ch1)
	close(ch2)
	n := CheckChanClose(ch1, ch2)
	if n != 2 {
		t.Errorf("CheckChanClose(closed, closed) = %d, want 2", n)
	}
}

func TestCheckChanClose_Mixed(t *testing.T) {
	ch1 := make(chan struct{})
	ch2 := make(chan struct{})
	ch3 := make(chan struct{})
	close(ch1)
	close(ch3)
	n := CheckChanClose(ch1, ch2, ch3)
	if n != 2 {
		t.Errorf("CheckChanClose(closed, open, closed) = %d, want 2", n)
	}
}

func TestCheckChanClose_MixedWithNil(t *testing.T) {
	ch1 := make(chan struct{})
	ch2 := make(chan struct{})
	close(ch1)
	n := CheckChanClose(ch1, nil, ch2, nil)
	if n != 1 {
		t.Errorf("CheckChanClose(closed, nil, open, nil) = %d, want 1", n)
	}
}

// ============================================================================
// WaitChanClose 测试
// ============================================================================

func TestWaitChanClose_EmptyInput(t *testing.T) {
	ctx := context.Background()
	n := WaitChanClose(ctx)
	if n != 0 {
		t.Errorf("WaitChanClose(ctx) = %d, want 0", n)
	}
}

func TestWaitChanClose_NilChannel(t *testing.T) {
	ctx := context.Background()
	n := WaitChanClose(ctx, nil, nil)
	if n != 0 {
		t.Errorf("WaitChanClose(ctx, nil, nil) = %d, want 0", n)
	}
}

func TestWaitChanClose_AllAlreadyClosed(t *testing.T) {
	ctx := context.Background()
	ch1 := make(chan struct{})
	ch2 := make(chan struct{})
	close(ch1)
	close(ch2)
	n := WaitChanClose(ctx, ch1, ch2)
	if n != 2 {
		t.Errorf("WaitChanClose(ctx, closed, closed) = %d, want 2", n)
	}
}

func TestWaitChanClose_WaitForClose(t *testing.T) {
	ctx := context.Background()
	ch := make(chan struct{})

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		time.Sleep(10 * time.Millisecond)
		close(ch)
	}()

	n := WaitChanClose(ctx, ch)
	if n != 1 {
		t.Errorf("WaitChanClose(ctx, ch) = %d, want 1", n)
	}
	wg.Wait()
}

func TestWaitChanClose_ContextCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	ch1 := make(chan struct{})
	ch2 := make(chan struct{})
	close(ch1)
	// ch2 保持打开

	go func() {
		time.Sleep(10 * time.Millisecond)
		cancel()
	}()

	n := WaitChanClose(ctx, ch1, ch2)
	// ch1 已关闭（等待到了），ch2 未关闭（context 取消后非阻塞检查）
	if n != 1 {
		t.Errorf("WaitChanClose with cancel = %d, want 1", n)
	}
}

func TestWaitChanClose_ContextTimeout(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	ch1 := make(chan struct{})
	ch2 := make(chan struct{})
	ch3 := make(chan struct{})
	close(ch1)
	close(ch2)
	// ch3 保持打开，会导致超时

	n := WaitChanClose(ctx, ch1, ch2, ch3)
	// ch1, ch2 已关闭，ch3 超时时非阻塞检查返回 0
	if n != 2 {
		t.Errorf("WaitChanClose with timeout = %d, want 2", n)
	}
}

func TestWaitChanClose_ContextCanceledWithSomeAlreadyClosed(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	ch1 := make(chan struct{})
	ch2 := make(chan struct{}) // 永远不关闭
	ch3 := make(chan struct{})
	close(ch1)
	close(ch3)

	go func() {
		time.Sleep(10 * time.Millisecond)
		cancel()
	}()

	n := WaitChanClose(ctx, ch1, ch2, ch3)
	// ch1 关闭（等待到），ch2 未关闭（context 取消时正在等待），ch3 关闭（非阻塞检查到）
	if n != 2 {
		t.Errorf("WaitChanClose mixed = %d, want 2", n)
	}
}

func TestWaitChanClose_MixedWithNil(t *testing.T) {
	ctx := context.Background()
	ch1 := make(chan struct{})
	ch2 := make(chan struct{})
	close(ch1)
	close(ch2)
	n := WaitChanClose(ctx, nil, ch1, nil, ch2, nil)
	if n != 2 {
		t.Errorf("WaitChanClose with nil = %d, want 2", n)
	}
}

// ============================================================================
// DrainChan 测试
// ============================================================================

func TestDrainChan_EmptyChannel(t *testing.T) {
	ch := make(chan int, 10)
	var count int
	DrainChan(ch, func(v int) { count++ })
	if count != 0 {
		t.Errorf("DrainChan empty = %d, want 0", count)
	}
}

func TestDrainChan_WithData(t *testing.T) {
	ch := make(chan int, 10)
	ch <- 1
	ch <- 2
	ch <- 3

	var sum int
	DrainChan(ch, func(v int) { sum += v })
	if sum != 6 {
		t.Errorf("DrainChan sum = %d, want 6", sum)
	}
}

func TestDrainChan_ClosedChannel(t *testing.T) {
	ch := make(chan int, 10)
	ch <- 1
	ch <- 2
	close(ch)

	var sum int
	DrainChan(ch, func(v int) { sum += v })
	if sum != 3 {
		t.Errorf("DrainChan closed = %d, want 3", sum)
	}
}

func TestDrainChan_StringType(t *testing.T) {
	ch := make(chan string, 10)
	ch <- "hello"
	ch <- " "
	ch <- "world"

	var result string
	DrainChan(ch, func(v string) { result += v })
	if result != "hello world" {
		t.Errorf("DrainChan string = %q, want %q", result, "hello world")
	}
}

func TestDrainChan_StructType(t *testing.T) {
	type item struct {
		id   int
		name string
	}
	ch := make(chan item, 10)
	ch <- item{1, "a"}
	ch <- item{2, "b"}

	var items []item
	DrainChan(ch, func(v item) { items = append(items, v) })
	if len(items) != 2 {
		t.Errorf("DrainChan struct len = %d, want 2", len(items))
	}
	if items[0].id != 1 || items[1].id != 2 {
		t.Errorf("DrainChan struct = %+v, want [{1 a} {2 b}]", items)
	}
}

func TestDrainChan_NonBlocking(t *testing.T) {
	ch := make(chan int, 10)
	ch <- 1
	ch <- 2

	// DrainChan 应该是非阻塞的，不会等待新数据
	done := make(chan struct{})
	go func() {
		var count int
		DrainChan(ch, func(v int) { count++ })
		close(done)
	}()

	select {
	case <-done:
		// 正常完成
	case <-time.After(100 * time.Millisecond):
		t.Error("DrainChan should be non-blocking")
	}
}

func TestDrainChan_PartialDrain(t *testing.T) {
	ch := make(chan int, 10)
	ch <- 1
	ch <- 2
	ch <- 3

	// 先 drain 一部分
	var first int
	DrainChan(ch, func(v int) {
		if first == 0 {
			first = v
		}
	})

	// channel 应该已经被清空
	select {
	case v := <-ch:
		t.Errorf("channel should be empty, got %d", v)
	default:
		// 正确，channel 为空
	}
}
