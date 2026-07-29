package concurrenthashmap

import (
	"maps"
	"sync"
)

// bucket 是 ConcurrentHashMap 的内部分片，各自独立持有一把读写锁。
type bucket[K Key, V any] struct {
	rw sync.RWMutex
	m  map[K]V
}

func newBucket[K Key, V any]() *bucket[K, V] {
	return &bucket[K, V]{m: make(map[K]V)}
}

func (b *bucket[K, V]) get(k K) (v V, ok bool) {
	b.rw.RLock()
	defer b.rw.RUnlock()
	v, ok = b.m[k]
	return
}

func (b *bucket[K, V]) set(k K, v V) {
	b.rw.Lock()
	defer b.rw.Unlock()
	b.m[k] = v
}

func (b *bucket[K, V]) del(k K) {
	b.rw.Lock()
	defer b.rw.Unlock()
	delete(b.m, k)
}

func (b *bucket[K, V]) loadAndDelete(k K) (V, bool) {
	b.rw.Lock()
	defer b.rw.Unlock()
	v, ok := b.m[k]
	delete(b.m, k)
	return v, ok
}

func (b *bucket[K, V]) loadAndDeleteIf(k K, f func(V) bool) (V, bool) {
	b.rw.Lock()
	defer b.rw.Unlock()
	v, ok := b.m[k]
	if ok && f(v) {
		delete(b.m, k)
		return v, true
	}
	return zero[V](), false
}

// loadAndDeleteAll 将 bucket 中所有元素复制到 m 中，然后清空 bucket。
func (b *bucket[K, V]) loadAndDeleteAll(m map[K]V) {
	b.rw.Lock()
	defer b.rw.Unlock()
	maps.Copy(m, b.m)
	clear(b.m)
}

// getOrSet 先用读锁探测，未命中才升级为写锁并 double check，保证 f 只执行一次。
func (b *bucket[K, V]) getOrSet(k K, f func() V) (v V, found bool) {
	b.rw.RLock()
	v, found = b.m[k]
	if found {
		b.rw.RUnlock()
		return
	}
	b.rw.RUnlock()

	b.rw.Lock()
	defer b.rw.Unlock()
	if v, found = b.m[k]; found { // double check
		return
	}
	v = f()
	b.m[k] = v
	return v, false
}

// getAndDo 取写锁而非读锁，使同一 key 上的多次 do 之间也互斥。
func (b *bucket[K, V]) getAndDo(k K, do func(V)) bool {
	b.rw.Lock()
	defer b.rw.Unlock()
	v, found := b.m[k]
	if found {
		do(v)
		return true
	}
	return false
}

// getOrSetAndDo 把查询、创建、使用三步放在同一次加锁内，中间没有窗口期。
func (b *bucket[K, V]) getOrSetAndDo(k K, set func() (V, bool), do func(V)) bool {
	b.rw.Lock()
	defer b.rw.Unlock()
	if v, found := b.m[k]; found {
		do(v)
		return true
	}
	v, ok := set()
	if ok {
		b.m[k] = v
		do(v)
		return true
	}
	return false
}

func (b *bucket[K, V]) swap(k K, v V) (old V, loaded bool) {
	b.rw.Lock()
	defer b.rw.Unlock()
	old, loaded = b.m[k]
	b.m[k] = v
	return
}

func (b *bucket[K, V]) compareAndSwap(k K, old, new V, eq func(V, V) bool) bool {
	b.rw.Lock()
	defer b.rw.Unlock()
	if v, ok := b.m[k]; ok && eq(v, old) {
		b.m[k] = new
		return true
	}
	return false
}

func (b *bucket[K, V]) compareAndDelete(k K, old V, eq func(V, V) bool) bool {
	b.rw.Lock()
	defer b.rw.Unlock()
	if v, ok := b.m[k]; ok && eq(v, old) {
		delete(b.m, k)
		return true
	}
	return false
}

// filter 返回 true 表示 f 要求停止整轮遍历，调用方不应再处理后续 bucket。
func (b *bucket[K, V]) filter(f func(K, V) (remove, stop bool)) bool {
	b.rw.Lock()
	defer b.rw.Unlock()
	for k, v := range b.m {
		remove, stop := f(k, v)
		if remove {
			delete(b.m, k)
		}
		if stop {
			return true
		}
	}
	return false
}

// iterate 返回 true 表示 f 要求停止整轮遍历，调用方不应再处理后续 bucket。
func (b *bucket[K, V]) iterate(f func(K, V) bool) bool {
	b.rw.RLock()
	defer b.rw.RUnlock()
	for k, v := range b.m {
		if f(k, v) {
			return true
		}
	}
	return false
}

func (b *bucket[K, V]) len() int {
	b.rw.RLock()
	defer b.rw.RUnlock()
	return len(b.m)
}

func zero[T any]() (t T) {
	return
}
