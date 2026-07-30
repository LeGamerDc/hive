// Package ringbuffer 提供一个固定容量、带单调序号的并发安全环形队列。
//
// 每个入队元素拿到一个全局单调递增的序号（seq），序号从 1 开始，0 保留为"无效序号"哨兵。
// 序号可以带出队列之外（例如随消息一起发出去），之后用 Commit(seq) 回来批量确认。
//
// # 两种消费模式
//
// 队列模式：Take 取走全部未提交元素并一次性提交，适合简单的生产者-消费者。
//
//	rb := ringbuffer.New[Task](1000)
//	rb.Push(task)
//	for _, t := range rb.Take() { process(t) }
//
// 确认模式：Iter 遍历未提交元素而不消费，收到确认后再 Commit，
// 适合重传窗口、消息重试等"发出去但还不能丢"的场景。
//
//	seq, _, _ := rb.Push(msg)
//	sendAsync(msg, seq)
//	// ... 收到 ACK 之后
//	rb.Commit(ackedSeq)          // seq 及之前的全部标记为已提交
//	rb.Iter(func(seq uint64, m Message) bool { resend(m, seq); return true }) // 重发未确认的
//
// # 两种写入策略
//
// Push 永不失败，队列满时覆盖最老的未提交元素并返回给调用方；TryPush 满时直接失败，
// 把压力顶回给调用方（背压）。
//
//	if _, ok := rb.TryPush(req); !ok {
//	    return ErrBufferFull
//	}
//
// # 调用约束
//
// 所有方法并发安全，但都不等待条件变化：空队列 Take 立刻返回 nil，满队列 TryPush
// 立刻返回 false，它不是 channel 的替代品。除 Cap 外的方法共用同一把 sync.Mutex，
// 因此仍可能等待其他操作释放锁；尤其 Iter 回调执行期间会阻塞所有其他操作。
package ringbuffer

import (
	"sync"
)

// RingBuffer 是一个固定容量的环形队列，容量创建后不可变，也不会扩容。
// 零值不可用，必须通过 New 创建。
type RingBuffer[T any] struct {
	mu       sync.Mutex
	data     []T
	capacity int
	head     uint64 // 下一个写入位置的序号（单调递增）
	tail     uint64 // 最早未提交元素的序号
}

// New 创建容量为 capacity 的 RingBuffer，底层数组一次性分配到位。
// capacity 必须 >= 1，否则 panic：传 0 或负数一律视为编程错误，不做静默兜底。
func New[T any](capacity int) *RingBuffer[T] {
	if capacity <= 0 {
		panic("ringbuffer: capacity must be positive")
	}
	return &RingBuffer[T]{
		data:     make([]T, capacity),
		capacity: capacity,
		head:     1, // 从 1 开始，0 表示无效序号
		tail:     1,
	}
}

// Push 把 item 追加到队尾，永远成功。队列已满时覆盖最早的未提交元素。
//
// 返回值：
//   - seq：item 拿到的序号，恒 >= 1。
//   - evicted / ok：ok == true 表示发生了淘汰，evicted 是被挤掉的元素——与 Go 里 ok
//     通常表示"成功"的习惯相反。ok == false 时 evicted 是 T 的零值，没有意义。
//
// 不想丢数据就用 TryPush。
func (r *RingBuffer[T]) Push(item T) (seq uint64, evicted T, ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	seq = r.head
	idx := int(seq % uint64(r.capacity)) //nolint:gosec // capacity 在 New 里校验 > 0，取模结果必然落在 [0, capacity)
	evicted = r.data[idx]

	// 已满：这次写入会覆盖最老的未提交元素
	ok = r.head-r.tail >= uint64(r.capacity) //nolint:gosec // capacity 在 New 里校验 > 0

	r.data[idx] = item
	r.head++

	if ok {
		r.tail++
	}

	return seq, evicted, ok
}

// TryPush 尝试把 item 追加到队尾。队列已满时返回 (0, false) 且不做任何修改，现有元素一个都不丢。
// 成功时返回 (seq, true)，seq 恒 >= 1，所以返回值 0 一定意味着失败。
func (r *RingBuffer[T]) TryPush(item T) (seq uint64, ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.head-r.tail >= uint64(r.capacity) { //nolint:gosec // capacity 在 New 里校验 > 0
		return 0, false
	}

	seq = r.head
	idx := int(seq % uint64(r.capacity)) //nolint:gosec // capacity 在 New 里校验 > 0，取模结果必然落在 [0, capacity)
	r.data[idx] = item
	r.head++

	return seq, true
}

// Take 取走全部未提交元素并一次性提交，按入队顺序返回。队列为空时返回 nil。
//
// 返回的是新分配的副本，可以带到锁外慢慢处理；代价是每次调用一次分配。
// 想避免这次分配、或者需要"先看再确认"，用 Iter + Commit。
func (r *RingBuffer[T]) Take() []T {
	r.mu.Lock()
	defer r.mu.Unlock()

	n := int(r.head - r.tail) //nolint:gosec // 不变量 head >= tail 且差值 <= capacity(int)
	if n <= 0 {
		return nil
	}

	result := make([]T, n)
	p := int(r.tail % uint64(r.capacity)) //nolint:gosec // capacity 在 New 里校验 > 0，取模结果必然落在 [0, capacity)
	q := int(r.head % uint64(r.capacity)) //nolint:gosec // 同上

	if p < q {
		copy(result, r.data[p:q])
		r.zero(r.data[p:q])
	} else {
		// 数据跨越数组边界，分两段
		copy(result, r.data[p:])
		copy(result[r.capacity-p:], r.data[:q])
		r.zero(r.data[p:])
		r.zero(r.data[:q])
	}

	r.tail = r.head
	return result
}

// Iter 按序号从小到大遍历所有未提交元素，不提交、不删除，也不分配内存。
//
// fn 返回 cont=true 继续，返回 false 立即停止；注意这与本仓库 lru 的 Evict 回调
// （返回 true 停止）相反。
//
// 整个遍历持锁，因此 fn 必须快速返回、不能阻塞，也不能调用本 RingBuffer 的任何方法
// （含 Commit），否则死锁。典型写法是在 fn 里记下要提交到的序号，遍历结束后再 Commit 一次。
func (r *RingBuffer[T]) Iter(fn func(seq uint64, item T) (cont bool)) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.head <= r.tail {
		return
	}

	p := int(r.tail % uint64(r.capacity)) //nolint:gosec // capacity 在 New 里校验 > 0，取模结果必然落在 [0, capacity)
	q := int(r.head % uint64(r.capacity)) //nolint:gosec // 同上
	seq := r.tail

	if p < q {
		for i := p; i < q; i++ {
			if !fn(seq, r.data[i]) {
				return
			}
			seq++
		}
	} else {
		// 数据跨越数组边界：先遍历 [p, capacity)，再遍历 [0, q)
		for i := p; i < r.capacity; i++ {
			if !fn(seq, r.data[i]) {
				return
			}
			seq++
		}
		for i := 0; i < q; i++ {
			if !fn(seq, r.data[i]) {
				return
			}
			seq++
		}
	}
}

// Commit 提交到 seq（含）为止：seq 及之前的元素全部移出队列，槽位清零以便 GC 回收。
// 幂等，用同一个 seq 重复调用是安全的；复杂度 O(本次提交的元素数)。
//
// 边界行为：
//   - seq 早于当前进度（已提交过）：无操作，不会回退。
//   - seq 超过队列里最大的序号：不是无操作，而是钳到队尾，即提交全部未提交元素，
//     效果等同于丢弃版的 Take。
func (r *RingBuffer[T]) Commit(seq uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()

	// 计算新的 tail（seq+1，因为 seq 是 inclusive）。
	// 先判断超界再做加法，避免 seq == math.MaxUint64 时 seq+1 回绕为 0。
	n := r.head
	if seq < r.head {
		n = seq + 1
	}

	// seq 已经被提交过了
	if n <= r.tail {
		return
	}

	// 清零已提交的槽位，让指针类型的 T 能被 GC 回收
	p := int(r.tail % uint64(r.capacity)) //nolint:gosec // capacity 在 New 里校验 > 0，取模结果必然落在 [0, capacity)
	q := int(n % uint64(r.capacity))      //nolint:gosec // 同上
	if p < q {
		r.zero(r.data[p:q])
	} else {
		r.zero(r.data[p:])
		r.zero(r.data[:q])
	}
	r.tail = n
}

func (r *RingBuffer[T]) zero(v []T) {
	var zero T
	for i := range v {
		v[i] = zero
	}
}

// Len 返回未提交的元素数量，取值范围 [0, Cap()]。
func (r *RingBuffer[T]) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()

	return int(r.head - r.tail) //nolint:gosec // 不变量 head >= tail 且差值 <= capacity(int)
}

// Cap 返回创建时指定的容量。容量不可变，因此无需加锁。
func (r *RingBuffer[T]) Cap() int {
	return r.capacity
}

// IsFull 报告队列是否已满，即下一次 Push 是否会淘汰元素、TryPush 是否会失败。
// 返回值只是一个瞬时快照，并发写入下不能据此假定后续调用一定成功。
func (r *RingBuffer[T]) IsFull() bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.head-r.tail >= uint64(r.capacity) //nolint:gosec // capacity 在 New 里校验 > 0
}
