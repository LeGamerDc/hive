// Package concurrenthashmap 提供一个分片加锁的并发安全泛型哈希表。
//
// 数据按 Key.Hash() 分散到固定数量的 bucket，每个 bucket 一把 sync.RWMutex，
// 不同 bucket 的读写互不阻塞。
//
// 相比 sync.Map，本包的价值不在裸 Get/Set 的速度（Go 1.24 起 sync.Map 换成了
// HashTrieMap，单点读写更快），而在于：泛型强类型不装箱、写路径零分配；
// 提供 sync.Map 无法表达的**组合原子操作**（GetOrSetAndDo、GetAndDo、
// LoadAndDeleteIf、Filter）；以及按分片步进遍历的能力（IterateBucket + BucketCount）。
// 详见 README。
//
// # Key 约束
//
// Key 必须是自反（k == k）的具体 comparable 类型，并提供 Hash() uint32。
// 禁止使用 NaN、包含 NaN 的 struct/array，也禁止把接口类型作为 K 来承载动态 key；
// 这些值会破坏 Go map 的查找语义或在运行时 panic。包内已有 StrKey、Int64Key、
// Int32Key、UintKey 四个预定义实现。
//
// # 最小用法
//
//	m := concurrenthashmap.New[concurrenthashmap.StrKey, int](64)
//	m.Set("k", 100)
//	v, ok := m.Get("k") // v == 100, ok == true
//	m.Delete("k")
//
// 分片数建议取 runtime.GOMAXPROCS(0) * 8：过少会退化成全局锁，过多只是白占内存。
// 分片数在创建后不可更改，也不会自动 rehash。
//
// # 组合原子操作：worker 模式
//
// "如果 worker 不存在就创建它，然后向它投递任务"必须是一个原子步骤，
// 否则拿到 worker 之后它可能已经被别的 goroutine 销毁：
//
//	m.GetOrSetAndDo("worker-1",
//	    func() (*Worker, bool) { w := newWorker(); go w.run(); return w, true },
//	    func(w *Worker) {
//	        select {
//	        case w.jobs <- job: // channel 必须预留容量；持锁期间不能等待
//	        default:
//	            handleBusy(w)
//	        }
//	    },
//	)
//
// # 步进式遍历
//
// 对象量很大时一次性遍历会长时间占锁，可以按分片摊到时间轴上：
//
//	for i := 0; i < m.BucketCount(); i++ {
//	    m.IterateBucket(i, func(k K, v V) bool { process(k, v); return false })
//	    time.Sleep(interval)
//	}
//
// # 回调函数限制
//
// 所有接受回调的方法（GetOrSet、GetAndDo、GetOrSetAndDo、LoadAndDeleteIf、
// Iterate、IterateBucket、Filter）的回调都在持有 bucket 锁期间执行，因此：
//
//   - 必须快速返回，不能阻塞（等 channel、发网络请求、加别的锁都不行）；
//   - 禁止在回调内调用本 map 的任何方法，否则死锁。
//
// 锁不可重入是刻意的取舍：需要"读到值的同时干点别的"就用上面的组合方法，
// 而不是在回调里回调自己。
package concurrenthashmap

import (
	"math/rand"
)

// Key 是 ConcurrentHashMap 键的约束接口：comparable，并提供用于分片路由的 Hash。
//
// Hash 只用来选 bucket（取模），不参与桶内查找，桶内仍按 == 比较，
// 所以 Hash 冲突不会导致错误，只会让分布变差。相等的 key 必须返回相同 Hash；
// Hash 必须稳定、无副作用且可被多个 goroutine 并发调用。
//
// K 必须是自反（k == k）的具体类型。禁止 NaN、包含 NaN 的 struct/array，
// 也禁止以接口类型作为 K 来承载动态 key。前者会留下无法查找或删除的条目，
// 后者还可能因 slice、map、func 等动态值不可哈希而在运行时 panic。
// 预定义实现见 StrKey / Int64Key / Int32Key / UintKey。
type Key interface {
	Hash() uint32
	comparable
}

// ConcurrentHashMap 是一个并发安全的泛型哈希表。
// 通过将数据分散到多个 bucket 中，每个 bucket 独立加锁，
// 从而减少锁竞争，提高并发性能。
//
// 零值不可用，必须通过 New 创建。
type ConcurrentHashMap[K Key, V any] struct {
	bucketCount int
	buckets     []*bucket[K, V]
	equalFunc   func(V, V) bool // 用于 CAS 操作的比较函数
}

// Option 是 ConcurrentHashMap 的配置选项。
type Option[K Key, V any] func(*ConcurrentHashMap[K, V])

// WithEqualFunc 设置值的比较函数，用于 CompareAndSwap 和 CompareAndDelete。
// 值类型不受 comparable 约束（V 是 any），所以比较逻辑必须由使用方给出。
//
// 不设置时这两个方法**恒定返回 false 且不报错**——这是个静默失败的陷阱，
// 用到 CAS 就必须记得配上它。eq 在持锁期间调用，同样要快、不能阻塞。
func WithEqualFunc[K Key, V any](eq func(V, V) bool) Option[K, V] {
	return func(m *ConcurrentHashMap[K, V]) {
		m.equalFunc = eq
	}
}

// New 创建一个 ConcurrentHashMap。
//
// bucketCount 是分片数，建议取 CPU 核数的 4~16 倍；<= 0 时使用默认值 64。
// 分片数创建后不可更改，也不会自动 rehash，所以要按预期的并发度而不是元素数量来选。
func New[K Key, V any](bucketCount int, opts ...Option[K, V]) *ConcurrentHashMap[K, V] {
	if bucketCount <= 0 {
		bucketCount = 64 // 默认 64 个分片
	}
	m := &ConcurrentHashMap[K, V]{
		bucketCount: bucketCount,
		buckets:     make([]*bucket[K, V], bucketCount),
	}
	for i := 0; i < bucketCount; i++ {
		m.buckets[i] = newBucket[K, V]()
	}
	for _, opt := range opts {
		opt(m)
	}
	return m
}

// getBucket 根据 key 的 hash 值获取对应的 bucket。
func (m *ConcurrentHashMap[K, V]) getBucket(k K) *bucket[K, V] {
	idx := k.Hash() % uint32(m.bucketCount)
	return m.buckets[idx]
}

// Get 读取 key 对应的 value；不存在时返回 V 的零值和 false。只取分片读锁。
func (m *ConcurrentHashMap[K, V]) Get(k K) (v V, ok bool) {
	return m.getBucket(k).get(k)
}

// Set 设置 key-value，已存在则覆盖。只取分片写锁。
func (m *ConcurrentHashMap[K, V]) Set(k K, v V) {
	m.getBucket(k).set(k, v)
}

// Delete 删除 key，不存在时无操作。
func (m *ConcurrentHashMap[K, V]) Delete(k K) {
	m.getBucket(k).del(k)
}

// LoadAndDelete 原子地读取并删除 key，返回读到的值和它此前是否存在。
// 并发调用时只有一个 goroutine 会拿到 true，可以用来抢"谁负责清理这个值"。
func (m *ConcurrentHashMap[K, V]) LoadAndDelete(k K) (V, bool) {
	return m.getBucket(k).loadAndDelete(k)
}

// LoadAndDeleteIf 仅当 key 存在且 f(value) 返回 true 时读取并删除。
// 条件不满足（key 不存在或 f 返回 false）时返回 V 的零值和 false，不做任何修改。
//
// 注意：f 在持有分片写锁期间执行，必须快速完成且不能阻塞，也不能回调本 map。
func (m *ConcurrentHashMap[K, V]) LoadAndDeleteIf(k K, f func(V) bool) (V, bool) {
	return m.getBucket(k).loadAndDeleteIf(k, f)
}

// LoadAndDeleteAll 清空 map 并返回被删除的全部 key-value。
//
// 逐个分片加锁完成，**不是全局原子的**：清理靠前分片时，靠后分片仍可被写入，
// 这些新写入的值可能出现在返回结果里，也可能被漏掉（取决于时序）。
// 只适合在已经停止写入的场景（关闭、重建）使用。
func (m *ConcurrentHashMap[K, V]) LoadAndDeleteAll() map[K]V {
	result := make(map[K]V, m.Len())
	for _, b := range m.buckets {
		b.loadAndDeleteAll(result)
	}
	return result
}

// GetOrSet 读取 key，不存在则调用 f 创建并写入。
// 返回最终生效的值，以及它是否是**此前已存在**的值：
// found=true 表示读到了旧值（f 未被调用），found=false 表示刚由 f 创建。
//
// 先取读锁探测，未命中才升级为写锁并在锁内 double check，因此并发调用时
// f 只会被真正执行一次，不会出现"创建了两个只留一个"的浪费。
//
// 返回之后值随时可能被别的 goroutine 删除。需要"拿到值的同时做点什么"
// （典型如向刚创建的 worker 投递任务）请改用 GetOrSetAndDo。
//
// 注意：f 在持有分片写锁期间执行，必须快速完成且不能阻塞，也不能回调本 map。
func (m *ConcurrentHashMap[K, V]) GetOrSet(k K, f func() V) (v V, found bool) {
	return m.getBucket(k).getOrSet(k, f)
}

// GetAndDo 在 key 存在时对其 value 执行 do，返回 key 是否存在。
//
// do 在分片**写锁**内执行（而非读锁），因此有两重保证：执行期间该 value
// 不会被删除；同一个 key 上的多次 do 之间也互斥。V 按值传给 do：只有指针、
// map、slice 等引用语义的 value 才能直接改到底层对象；修改 int/struct 等值类型副本
// 不会写回 map。典型场景是向表内的 worker 投递任务——保证投递时 worker 还在。
//
// 注意：do 在持有锁期间执行，必须快速完成且不能阻塞，也不能回调本 map。
func (m *ConcurrentHashMap[K, V]) GetAndDo(k K, do func(V)) bool {
	return m.getBucket(k).getAndDo(k, do)
}

// GetOrSetAndDo 是 "取不到就创建，然后立刻使用" 的原子版本：
// key 存在则直接对旧值执行 do；不存在则调用 set 创建，成功后写入并对新值执行 do。
//
// set 的第二个返回值是"是否愿意创建"：返回 false 表示放弃，此时既不写入也不执行 do，
// 方法返回 false（例如已达上限、正在关闭）。其余情况返回 true。
//
// 查询、创建、使用三步全在同一次加锁内完成，中间没有窗口期，
// 因此新建的对象（如刚 go 起来的 worker）不会在被使用前就被别人摘走。
//
// 注意：set 和 do 都在持有锁期间执行，必须快速完成且不能阻塞，也不能回调本 map。
func (m *ConcurrentHashMap[K, V]) GetOrSetAndDo(k K, set func() (V, bool), do func(V)) bool {
	return m.getBucket(k).getOrSetAndDo(k, set, do)
}

// Swap 无条件写入新值并返回旧值。
// loaded 表示此前是否存在旧值；为 false 时 old 是 V 的零值。
func (m *ConcurrentHashMap[K, V]) Swap(k K, v V) (old V, loaded bool) {
	return m.getBucket(k).swap(k, v)
}

// CompareAndSwap 当 key 存在且当前值与 old 相等时，把它换成 new，返回是否成功。
// 相等性由 WithEqualFunc 提供的比较函数判定。
//
// 未通过 WithEqualFunc 设置比较函数时，本方法**恒定返回 false**且不报错。
func (m *ConcurrentHashMap[K, V]) CompareAndSwap(k K, old, new V) bool {
	if m.equalFunc == nil {
		return false
	}
	return m.getBucket(k).compareAndSwap(k, old, new, m.equalFunc)
}

// CompareAndDelete 当 key 存在且当前值与 old 相等时删除它，返回是否成功。
//
// 未通过 WithEqualFunc 设置比较函数时，本方法**恒定返回 false**且不报错。
func (m *ConcurrentHashMap[K, V]) CompareAndDelete(k K, old V) bool {
	if m.equalFunc == nil {
		return false
	}
	return m.getBucket(k).compareAndDelete(k, old, m.equalFunc)
}

// Iterate 遍历所有 key-value，f 返回 true 时停止。
//
// 起始 bucket 每次随机选取，然后环形走完全部分片。随机化是为了让"提前 stop"
// 的调用（例如每轮只处理 N 个）不会永远命中同一批分片而饿死其余分片。
// 分片内部按 Go map 的随机顺序遍历，因此整体顺序不可预期。
//
// 逐个分片加读锁，**不是全局快照**：遍历期间其他分片可自由增删，
// 一个元素可能在被看到之前就消失，也可能在遍历开始后才出现。
//
// 注意：f 在持有分片读锁期间执行，必须快速完成且不能阻塞，也不能回调本 map。
func (m *ConcurrentHashMap[K, V]) Iterate(f func(K, V) (stop bool)) {
	start := rand.Intn(m.bucketCount)
	end := start + m.bucketCount
	for i := start; i < end; i++ {
		if m.buckets[i%m.bucketCount].iterate(f) {
			return
		}
	}
}

// IterateBucket 只遍历第 idx 个分片，f 返回 true 时停止。
// idx 超出 [0, BucketCount()) 时静默无操作，不 panic 也不报错。
//
// 用于把一次大遍历摊到时间轴上，避免长时间占锁或制造瞬时尖峰：
//
//	for i := 0; i < m.BucketCount(); i++ {
//	    m.IterateBucket(i, func(k K, v V) bool { process(k, v); return false })
//	    time.Sleep(interval) // 控制遍历节奏
//	}
//
// 注意：f 在持有分片读锁期间执行，必须快速完成且不能阻塞，也不能回调本 map。
func (m *ConcurrentHashMap[K, V]) IterateBucket(idx int, f func(K, V) (stop bool)) {
	if idx >= 0 && idx < m.bucketCount {
		m.buckets[idx].iterate(f)
	}
}

// Filter 遍历所有元素，边看边删：f 返回 remove=true 删除当前元素，
// 返回 stop=true 结束遍历（remove 先生效）。
//
// 与 Iterate 的两点差别：Filter 取的是分片**写锁**（因为要删）；
// 分片顺序固定为 0..BucketCount()-1 而非随机起点，
// 所以配合 stop 做限量清理时，靠后的分片会被反复跳过——需要公平性就自己轮转起点。
//
// 注意：f 在持有分片写锁期间执行，必须快速完成且不能阻塞，也不能回调本 map。
func (m *ConcurrentHashMap[K, V]) Filter(f func(K, V) (remove, stop bool)) {
	for _, b := range m.buckets {
		if b.filter(f) {
			return
		}
	}
}

// Len 返回元素数量，O(BucketCount()) 逐分片累加。
//
// 结果是**近似值**：每个分片各自加锁计数，统计到后面时前面的分片可能已经变了，
// 因此返回的数字未必对应任何一个真实存在过的瞬间。适合做容量控制和监控，
// 不要用它做相等性断言。
func (m *ConcurrentHashMap[K, V]) Len() int {
	n := 0
	for _, b := range m.buckets {
		n += b.len()
	}
	return n
}

// BucketCount 返回分片数量。
// 配合 IterateBucket 用于步进式遍历。
func (m *ConcurrentHashMap[K, V]) BucketCount() int {
	return m.bucketCount
}
