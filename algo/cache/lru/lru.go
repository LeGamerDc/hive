// Package lru 提供 LRU（最近最少使用）淘汰顺序算法。
//
// 本包只维护访问顺序，不限制容量、不管理 TTL、也不会主动踢人：
// 容量上限、过期判定、清理节奏都由调用方在外层实现。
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
// value 内记录最后访问时刻，每次 Get 命中都刷新，链表顺序即空闲时长顺序：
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
// 这样提前 stop 的前提见 Evict 的说明。
//
// # 并发
//
// Cache 并发安全，所有操作（含 Get）都串行在同一把 sync.Mutex 下。
// 读并发高的场景不适合用它，原因见 README §4。
//
// # Key 约束
//
// K 的每个实际值都必须可哈希且满足自反性（k == k）。禁止 NaN、包含 NaN 的
// struct/array，以及用 any 等接口类型承载动态 key：前者插入后无法再被查找或删除，
// 会破坏 Cache 的 map/链表一致性；后者可能因动态值是 slice、map、func 而在运行时 panic。
package lru

import "sync"

// Cache 是最近最少使用（LRU）淘汰顺序算法的实现，并发安全。
// 零值不可用，必须通过 New 创建。创建后不可复制。
//
// Get 和 Set 都会把 key 标记为"最近使用"，Evict 按"最久未使用 → 最近使用"的顺序枚举。
// 注意 Get 也是写操作（命中要移动链表节点），因此读路径同样要抢全局锁。
//
// K 的取值约束见包注释。
type Cache[K comparable, V any] struct {
	cache map[K]*entry[K, V]
	root  entry[K, V] // 环形双向链表哨兵；next 为 MRU，prev 为 LRU
	mutex sync.Mutex
}

type entry[K comparable, V any] struct {
	prev, next *entry[K, V]
	key        K
	value      V
}

// New 创建一个空的 LRU Cache。不设容量上限，容量控制由调用方用 Len + Evict 实现。
func New[K comparable, V any]() *Cache[K, V] {
	c := &Cache[K, V]{
		cache: make(map[K]*entry[K, V]),
	}
	c.root.next = &c.root
	c.root.prev = &c.root
	return c
}

// 链表操作只在持有 mutex 时调用。entry 同时保存链接与数据，避免独立 list.Element 分配。
func (c *Cache[K, V]) unlink(e *entry[K, V]) {
	e.prev.next = e.next
	e.next.prev = e.prev
	e.prev = nil
	e.next = nil
}

func (c *Cache[K, V]) insertFront(e *entry[K, V]) {
	e.prev = &c.root
	e.next = c.root.next
	c.root.next.prev = e
	c.root.next = e
}

func (c *Cache[K, V]) moveToFront(e *entry[K, V]) {
	if c.root.next == e {
		return
	}
	c.unlink(e)
	c.insertFront(e)
}

// Len 返回当前元素数量。全程持锁统计，结果精确。
func (c *Cache[K, V]) Len() int {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return len(c.cache)
}

// Get 返回 key 对应的 value；不存在时返回 V 的零值和 false。
// 命中会把 key 标记为"最近使用"，因此 Get 会修改内部状态，不是只读操作。
func (c *Cache[K, V]) Get(k K) (v V, ok bool) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if elem, hit := c.cache[k]; hit {
		c.moveToFront(elem)
		return elem.value, true
	}
	return
}

// Set 写入 key-value，已存在则覆盖并标记为"最近使用"。
// Set 永远成功，不会因元素过多而失败或自动淘汰——容量控制是调用方的责任。
func (c *Cache[K, V]) Set(k K, v V) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if elem, hit := c.cache[k]; hit {
		c.moveToFront(elem)
		elem.value = v
		return
	}

	elem := &entry[K, V]{key: k, value: v}
	c.cache[k] = elem
	c.insertFront(elem)
}

// Remove 删除指定 key，key 不存在时无操作。
func (c *Cache[K, V]) Remove(k K) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if elem, hit := c.cache[k]; hit {
		c.unlink(elem)
		delete(c.cache, k)
	}
}

// Reset 清空所有元素，O(1)：整体丢弃内部 map 与链表交给 GC，不逐个删除。
func (c *Cache[K, V]) Reset() {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	c.cache = make(map[K]*entry[K, V])
	c.root.next = &c.root
	c.root.prev = &c.root
}

// Evict 从最久未使用的一端向最近使用的一端遍历，对每个元素调用 fn，O(k)（k 为实际遍历数）。
//
// fn 的两个返回值互相独立：evict 决定是否删除当前元素（连同链表与 map 中的表项），
// stop 决定是否结束本次遍历。evict 先生效，所以 (true, true) 表示"删掉这一个然后停"。
// fn 一次也不被调用的情况只有一种：Cache 为空。
//
// ⚠️ 遍历与删除在同一次加锁内完成，中途不释放锁：fn 内禁止调用 Cache 的任何方法
// （Get/Set/Remove/Len/Evict），sync.Mutex 不可重入，会立刻自死锁；fn 也不应阻塞或做耗时工作。
//
// 只有当判据与 LRU 顺序单调一致时才可以用 stop 提前收尾：按"空闲时长"清理成立
// （每次 Get 都刷新时间戳，链表顺序即空闲时长顺序）；按写入时确定的绝对过期时刻则不成立——
// Get 只挪动链表位置而不改变过期时刻，提前 stop 会漏掉排在前面的过期元素，必须扫完整条链表。
func (c *Cache[K, V]) Evict(fn func(K, V) (evict, stop bool)) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	for e := c.root.prev; e != &c.root; {
		next := e.prev

		evict, stop := fn(e.key, e.value)
		if evict {
			c.unlink(e)
			delete(c.cache, e.key)
		}
		if stop {
			return
		}
		e = next
	}
}
