// Package lru 提供 LRU（最近最少使用）淘汰顺序算法。
//
// 本包实现的是淘汰策略，而不是完整的缓存组件：它不限制容量、不管理 TTL、
// 也不会主动踢人，只回答"按最近使用程度排序，现在谁最该被淘汰"。
// 容量上限、过期判定、清理节奏由调用方在外层决定。
//
// # 最小用法
//
//	c := lru.New[string, int]()
//	c.Set("k", 100)
//	v, ok := c.Get("k") // v == 100, ok == true
//	c.Remove("k")
//
// # 在其上实现容量上限
//
//	type Bounded[K comparable, V any] struct {
//	    algo *lru.Cache[K, V]
//	    cap  int
//	}
//
//	func (b *Bounded[K, V]) Set(k K, v V) {
//	    if b.algo.Len() >= b.cap {
//	        // 淘汰一个最久未使用的元素，然后停止遍历
//	        b.algo.Evict(func(K, V) (evict, stop bool) { return true, true })
//	    }
//	    b.algo.Set(k, v)
//	}
//
// # 在其上实现按空闲时间清理
//
//	type entry struct {
//	    val    Value
//	    lastAt atomic.Int64 // 每次 Get 命中都刷新
//	}
//
//	func (c *Idle) Sweep(nowMs int64) {
//	    c.algo.Evict(func(_ string, e *entry) (evict, stop bool) {
//	        if nowMs-e.lastAt.Load() < c.maxIdleMs {
//	            return false, true // 更靠前的元素更活跃，不可能更空闲
//	        }
//	        return true, false
//	    })
//	}
//
// 上面提前 stop 的写法，前提是**判据与 LRU 顺序单调一致**（每次 Get 都刷新时间戳，
// 于是链表顺序就是空闲时长顺序）。如果记录的是写入时设定的绝对过期时刻，
// Get 只挪动链表位置而不会改变过期时刻，链表顺序与过期顺序脱钩，
// 提前 stop 会漏掉排在前面的过期元素——这种场景必须让 stop 恒为 false，扫完整条链表。
//
// # 并发
//
// Cache 并发安全，所有操作（含 Get）都串行在同一把 sync.Mutex 下。
// 读并发高的场景请改用 algo/cache/sieve。
//
// # Key 约束
//
// K 的每个实际值都必须可哈希且满足自反性（k == k）。禁止使用 NaN 或包含 NaN 的
// struct/array 作为 key：这类值虽然类型满足 comparable，但无法被 map 再次查找或删除，
// 会破坏 Cache 的 map/链表一致性。
//
// 也禁止用 any 或其他接口类型作为 K 来承载动态 key。Go 1.20+ 允许接口类型满足
// comparable 约束，但接口中的 slice、map、func 等动态值会在 map 操作时 panic；
// 接口中的 NaN 仍会触发上述非自反问题。
package lru

import (
	"container/list"
	"sync"
)

// Cache 是最近最少使用（LRU）淘汰顺序算法的实现。
//
// Get 和 Set 都会把 key 标记为"最近使用"（移到链表头部）；
// Evict 按"最久未使用 → 最近使用"的顺序枚举元素，由回调决定淘汰与否。
//
// Cache 并发安全。注意 Get 也是写操作（命中要移动链表节点），
// 因此读路径同样要抢全局锁，高并发读场景下吞吐不如 sieve.Cache。
//
// K 的实际值必须可哈希且满足 k == k；不得使用 NaN、包含 NaN 的复合值，
// 或用接口类型承载动态 key。详见包注释的 Key 约束。
//
// 零值不可用，必须通过 New 创建。
type Cache[K comparable, V any] struct {
	cache map[K]*list.Element
	queue *list.List
	mutex sync.Mutex
}

type entry[K comparable, V any] struct {
	key   K
	value V
}

// New 创建一个空的 LRU Cache。不设容量上限——容量控制由调用方通过 Len + Evict 实现。
func New[K comparable, V any]() *Cache[K, V] {
	return &Cache[K, V]{
		cache: make(map[K]*list.Element),
		queue: list.New(),
	}
}

// Len 返回当前元素数量，精确值（全程持锁统计）。
func (c *Cache[K, V]) Len() int {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return len(c.cache)
}

// Get 返回 key 对应的 value；不存在时返回 V 的零值和 false。
// 命中会把 key 标记为"最近使用"，因此 Get 会修改内部状态，不能视为只读操作。
func (c *Cache[K, V]) Get(k K) (v V, ok bool) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if elem, hit := c.cache[k]; hit {
		c.queue.MoveToFront(elem)
		return elem.Value.(*entry[K, V]).value, true
	}
	return
}

// Set 写入 key-value。key 已存在时覆盖 value，并把它标记为"最近使用"。
// Set 永远成功，不会因为元素过多而失败或自动淘汰——容量控制是调用方的责任。
func (c *Cache[K, V]) Set(k K, v V) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if elem, hit := c.cache[k]; hit {
		c.queue.MoveToFront(elem)
		elem.Value.(*entry[K, V]).value = v
		return
	}

	elem := c.queue.PushFront(&entry[K, V]{key: k, value: v})
	c.cache[k] = elem
}

// Remove 删除指定 key，key 不存在时无操作。
func (c *Cache[K, V]) Remove(k K) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if elem, hit := c.cache[k]; hit {
		c.queue.Remove(elem)
		delete(c.cache, k)
	}
}

// Reset 清空所有元素。内部 map 与链表被整体丢弃交给 GC，不逐个删除，因此是 O(1)。
func (c *Cache[K, V]) Reset() {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	c.cache = make(map[K]*list.Element)
	c.queue.Init()
}

// Evict 从最久未使用的一端向最近使用的一端遍历，对每个元素调用 fn。
//
// fn 的两个返回值互相独立：
//   - evict == true：删除当前元素（连同它在链表和 map 中的表项）。
//   - stop == true：本次遍历到此为止，不再看更近使用的元素。
//     注意 evict 先生效，所以 (true, true) 表示"删掉这一个然后停"。
//
// fn 一次也不被调用的情况只有一种：Cache 为空。
//
// 整个遍历与删除都在同一次加锁内完成，中途不释放锁。因此：
//
//	fn 内禁止调用 Cache 的任何方法（Get/Set/Remove/Len/Evict），
//	sync.Mutex 不可重入，会立刻自死锁。fn 也不应阻塞或做耗时工作。
//
// 典型用法：
//
//	// 淘汰一个最久未使用的元素
//	cache.Evict(func(K, V) (evict, stop bool) { return true, true })
//
//	// 扫描整条链表，淘汰所有过期元素
//	cache.Evict(func(_ string, v *Entry) (evict, stop bool) {
//	    return v.ExpireAt.Before(now), false
//	})
//
// 只有当判据与 LRU 顺序单调一致时（例如按"空闲时长"、且每次 Get 都刷新时间戳）
// 才可以用 stop 提前收尾；按写入时确定的绝对过期时刻判断则不行，详见包注释。
func (c *Cache[K, V]) Evict(fn func(K, V) (evict, stop bool)) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	for elem := c.queue.Back(); elem != nil; {
		e := elem.Value.(*entry[K, V])
		next := elem.Prev()

		evict, stop := fn(e.key, e.value)
		if evict {
			c.queue.Remove(elem)
			delete(c.cache, e.key)
		}
		if stop {
			return
		}
		elem = next
	}
}
