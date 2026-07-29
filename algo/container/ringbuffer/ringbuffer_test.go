package ringbuffer

import (
	"math"
	"sync"
	"sync/atomic"
	"testing"
)

func TestNew(t *testing.T) {
	rb := New[int](10)
	if rb.Cap() != 10 {
		t.Errorf("Cap() = %d, want 10", rb.Cap())
	}
	if rb.Len() != 0 {
		t.Errorf("Len() = %d, want 0", rb.Len())
	}
}

func TestNew_ZeroCapacity(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Error("expected panic for zero capacity")
		}
	}()
	New[int](0)
}

func TestNew_NegativeCapacity(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Error("expected panic for negative capacity")
		}
	}()
	New[int](-1)
}

func TestPush_NoOverflow(t *testing.T) {
	rb := New[int](5)

	for i := 1; i <= 5; i++ {
		seq, evicted, ok := rb.Push(i * 10)
		if ok {
			t.Errorf("Push(%d): unexpected eviction", i*10)
		}
		if evicted != 0 {
			t.Errorf("Push(%d): evicted = %d, want 0", i*10, evicted)
		}
		if seq != uint64(i) {
			t.Errorf("Push(%d): seq = %d, want %d", i*10, seq, i)
		}
	}

	if rb.Len() != 5 {
		t.Errorf("Len() = %d, want 5", rb.Len())
	}
	if !rb.IsFull() {
		t.Error("IsFull() = false, want true")
	}
}

func TestPush_WithOverflow(t *testing.T) {
	rb := New[int](3)

	// 填满队列
	rb.Push(10)
	rb.Push(20)
	rb.Push(30)

	// 溢出 Push
	seq, evicted, ok := rb.Push(40)
	if !ok {
		t.Error("Push(40): expected eviction")
	}
	if evicted != 10 {
		t.Errorf("Push(40): evicted = %d, want 10", evicted)
	}
	if seq != 4 {
		t.Errorf("Push(40): seq = %d, want 4", seq)
	}

	// 验证队列内容
	items := rb.Take()
	expected := []int{20, 30, 40}
	if !sliceEqual(items, expected) {
		t.Errorf("Take() = %v, want %v", items, expected)
	}
}

func TestTryPush_NotFull(t *testing.T) {
	rb := New[int](3)

	seq, ok := rb.TryPush(10)
	if !ok {
		t.Error("TryPush(10): expected success")
	}
	if seq != 1 {
		t.Errorf("TryPush(10): seq = %d, want 1", seq)
	}

	seq, ok = rb.TryPush(20)
	if !ok {
		t.Error("TryPush(20): expected success")
	}
	if seq != 2 {
		t.Errorf("TryPush(20): seq = %d, want 2", seq)
	}
}

func TestTryPush_Full(t *testing.T) {
	rb := New[int](2)

	rb.TryPush(10)
	rb.TryPush(20)

	seq, ok := rb.TryPush(30)
	if ok {
		t.Error("TryPush(30): expected failure on full queue")
	}
	if seq != 0 {
		t.Errorf("TryPush(30): seq = %d, want 0", seq)
	}

	// 验证队列未被修改
	items := rb.Take()
	expected := []int{10, 20}
	if !sliceEqual(items, expected) {
		t.Errorf("Take() = %v, want %v", items, expected)
	}
}

func TestTake_Empty(t *testing.T) {
	rb := New[int](5)
	items := rb.Take()
	if items != nil {
		t.Errorf("Take() on empty = %v, want nil", items)
	}
}

func TestTake_Normal(t *testing.T) {
	rb := New[int](5)
	rb.Push(10)
	rb.Push(20)
	rb.Push(30)

	items := rb.Take()
	expected := []int{10, 20, 30}
	if !sliceEqual(items, expected) {
		t.Errorf("Take() = %v, want %v", items, expected)
	}

	// Take 后队列应为空
	if rb.Len() != 0 {
		t.Errorf("Len() after Take = %d, want 0", rb.Len())
	}

	// 再次 Take 应返回 nil
	items = rb.Take()
	if items != nil {
		t.Errorf("Take() after Take = %v, want nil", items)
	}
}

func TestTake_AfterOverflow(t *testing.T) {
	rb := New[int](3)

	// 添加 5 个元素，容量只有 3
	for i := 1; i <= 5; i++ {
		rb.Push(i * 10)
	}

	items := rb.Take()
	expected := []int{30, 40, 50} // 最老的 10, 20 被淘汰
	if !sliceEqual(items, expected) {
		t.Errorf("Take() = %v, want %v", items, expected)
	}
}

func TestIter_Normal(t *testing.T) {
	rb := New[int](5)
	rb.Push(10)
	rb.Push(20)
	rb.Push(30)

	var seqs []uint64
	var items []int
	rb.Iter(func(seq uint64, item int) bool {
		seqs = append(seqs, seq)
		items = append(items, item)
		return true
	})

	expectedSeqs := []uint64{1, 2, 3}
	expectedItems := []int{10, 20, 30}

	if !sliceEqualUint64(seqs, expectedSeqs) {
		t.Errorf("Iter seqs = %v, want %v", seqs, expectedSeqs)
	}
	if !sliceEqual(items, expectedItems) {
		t.Errorf("Iter items = %v, want %v", items, expectedItems)
	}

	// Iter 不应该移除元素
	if rb.Len() != 3 {
		t.Errorf("Len() after Iter = %d, want 3", rb.Len())
	}
}

func TestIter_StopEarly(t *testing.T) {
	rb := New[int](5)
	rb.Push(10)
	rb.Push(20)
	rb.Push(30)

	var items []int
	rb.Iter(func(seq uint64, item int) bool {
		items = append(items, item)
		return item != 20 // 遇到 20 停止
	})

	expected := []int{10, 20}
	if !sliceEqual(items, expected) {
		t.Errorf("Iter items = %v, want %v", items, expected)
	}
}

func TestIter_Empty(t *testing.T) {
	rb := New[int](5)

	count := 0
	rb.Iter(func(seq uint64, item int) bool {
		count++
		return true
	})

	if count != 0 {
		t.Errorf("Iter on empty called fn %d times, want 0", count)
	}
}

func TestCommit_Normal(t *testing.T) {
	rb := New[int](5)
	rb.Push(10) // seq=1
	rb.Push(20) // seq=2
	rb.Push(30) // seq=3

	rb.Commit(2) // 提交 seq 1 和 2

	if rb.Len() != 1 {
		t.Errorf("Len() after Commit(2) = %d, want 1", rb.Len())
	}

	items := rb.Take()
	expected := []int{30}
	if !sliceEqual(items, expected) {
		t.Errorf("Take() = %v, want %v", items, expected)
	}
}

func TestCommit_All(t *testing.T) {
	rb := New[int](5)
	rb.Push(10) // seq=1
	rb.Push(20) // seq=2
	rb.Push(30) // seq=3

	rb.Commit(3) // 提交所有

	if rb.Len() != 0 {
		t.Errorf("Len() after Commit(3) = %d, want 0", rb.Len())
	}
}

func TestCommit_PastSeq(t *testing.T) {
	rb := New[int](5)
	rb.Push(10) // seq=1
	rb.Push(20) // seq=2
	rb.Push(30) // seq=3

	rb.Commit(2) // 提交到 2
	rb.Commit(1) // 再次提交到 1（已经过期）

	// 应该没有影响
	if rb.Len() != 1 {
		t.Errorf("Len() after Commit(1) = %d, want 1", rb.Len())
	}
}

func TestCommit_FutureSeq(t *testing.T) {
	rb := New[int](5)
	rb.Push(10) // seq=1
	rb.Push(20) // seq=2

	rb.Commit(100) // 提交到未来的 seq

	// 应该提交所有
	if rb.Len() != 0 {
		t.Errorf("Len() after Commit(100) = %d, want 0", rb.Len())
	}
}

func TestCommit_MaxUint64(t *testing.T) {
	rb := New[int](5)
	rb.Push(10) // seq=1
	rb.Push(20) // seq=2

	rb.Commit(math.MaxUint64)

	if rb.Len() != 0 {
		t.Errorf("Len() after Commit(math.MaxUint64) = %d, want 0", rb.Len())
	}
}

func TestCommit_Empty(t *testing.T) {
	rb := New[int](5)
	rb.Commit(10) // 空队列提交

	// 不应该 panic
	if rb.Len() != 0 {
		t.Errorf("Len() = %d, want 0", rb.Len())
	}
}

func TestIterAndCommit_Pattern(t *testing.T) {
	rb := New[int](5)
	rb.Push(10) // seq=1
	rb.Push(20) // seq=2
	rb.Push(30) // seq=3
	rb.Push(40) // seq=4
	rb.Push(50) // seq=5

	// 模拟：遍历处理，处理成功的提交
	var lastSeq uint64
	rb.Iter(func(seq uint64, item int) bool {
		// 模拟处理，假设处理到 30 时失败
		if item >= 30 {
			return false
		}
		lastSeq = seq
		return true
	})

	// 提交成功处理的
	if lastSeq > 0 {
		rb.Commit(lastSeq)
	}

	// 验证剩余元素
	items := rb.Take()
	expected := []int{30, 40, 50}
	if !sliceEqual(items, expected) {
		t.Errorf("Take() = %v, want %v", items, expected)
	}
}

func TestCapacityOne(t *testing.T) {
	rb := New[int](1)

	seq, evicted, ok := rb.Push(10)
	if ok {
		t.Error("first Push should not evict")
	}
	if evicted != 0 {
		t.Errorf("evicted = %d, want 0", evicted)
	}
	if seq != 1 {
		t.Errorf("seq = %d, want 1", seq)
	}

	seq, evicted, ok = rb.Push(20)
	if !ok {
		t.Error("second Push should evict")
	}
	if evicted != 10 {
		t.Errorf("evicted = %d, want 10", evicted)
	}
	if seq != 2 {
		t.Errorf("seq = %d, want 2", seq)
	}

	items := rb.Take()
	if len(items) != 1 || items[0] != 20 {
		t.Errorf("Take() = %v, want [20]", items)
	}
}

// === 并发测试 ===

func TestConcurrent_Push(t *testing.T) {
	rb := New[int](100)
	var wg sync.WaitGroup
	n := 10
	perGoroutine := 100

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(base int) {
			defer wg.Done()
			for j := 0; j < perGoroutine; j++ {
				rb.Push(base*1000 + j)
			}
		}(i)
	}

	wg.Wait()

	// 由于容量限制，只能保留最后 100 个
	if rb.Len() != 100 {
		t.Errorf("Len() = %d, want 100", rb.Len())
	}
}

func TestConcurrent_PushAndTake(t *testing.T) {
	rb := New[int](50)
	var wg sync.WaitGroup
	var totalPushed atomic.Int64
	var totalTaken atomic.Int64

	// 多个生产者
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				rb.Push(j)
				totalPushed.Add(1)
			}
		}()
	}

	// 多个消费者
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				items := rb.Take()
				totalTaken.Add(int64(len(items)))
			}
		}()
	}

	wg.Wait()

	// 取出剩余
	items := rb.Take()
	totalTaken.Add(int64(len(items)))

	// 由于溢出，totalTaken <= totalPushed
	t.Logf("pushed: %d, taken: %d", totalPushed.Load(), totalTaken.Load())
}

func TestConcurrent_IterAndCommit(t *testing.T) {
	rb := New[int](100)
	var wg sync.WaitGroup

	// 生产者
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 500; i++ {
			rb.Push(i)
		}
	}()

	// 消费者（Iter + Commit 模式）
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			var lastSeq uint64
			rb.Iter(func(seq uint64, item int) bool {
				lastSeq = seq
				return true
			})
			if lastSeq > 0 {
				rb.Commit(lastSeq)
			}
		}
	}()

	wg.Wait()

	// 确保没有 panic 或死锁
	t.Logf("final len: %d", rb.Len())
}

// === Helper functions ===

func sliceEqual(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func sliceEqualUint64(a, b []uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// === Benchmark ===

func BenchmarkPush(b *testing.B) {
	rb := New[int](1000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rb.Push(i)
	}
}

func BenchmarkTryPush(b *testing.B) {
	rb := New[int](1000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, ok := rb.TryPush(i)
		if !ok {
			rb.Take() // 清空队列
		}
	}
}

func BenchmarkTake(b *testing.B) {
	rb := New[int](100)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := 0; j < 100; j++ {
			rb.Push(j)
		}
		rb.Take()
	}
}

func BenchmarkIter(b *testing.B) {
	rb := New[int](100)
	for i := 0; i < 100; i++ {
		rb.Push(i)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rb.Iter(func(seq uint64, item int) bool {
			return true
		})
	}
}

func BenchmarkPushParallel(b *testing.B) {
	rb := New[int](1000)
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			rb.Push(i)
			i++
		}
	})
}

func BenchmarkIterAndCommit(b *testing.B) {
	rb := New[int](100)
	for i := 0; i < 100; i++ {
		rb.Push(i)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var lastSeq uint64
		rb.Iter(func(seq uint64, item int) bool {
			lastSeq = seq
			return true
		})
		rb.Commit(lastSeq)
		// 重新填充
		for j := 0; j < 100; j++ {
			rb.Push(j)
		}
	}
}
