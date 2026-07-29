package concurrenthashmap

import (
	"maps"
	"sync"
)

// bucket 是 ConcurrentHashMap 的内部分片结构。
// 每个 bucket 独立持有一把读写锁，通过分片减少锁竞争。
type bucket[K Key, V any] struct {
	rw sync.RWMutex
	m  map[K]V
}

func newBucket[K Key, V any]() *bucket[K, V] {
	return &bucket[K, V]{m: make(map[K]V)}
}

// get 读取 key 对应的 value。
func (b *bucket[K, V]) get(k K) (v V, ok bool) {
	b.rw.RLock()
	defer b.rw.RUnlock()
	v, ok = b.m[k]
	return
}

// set 设置 key-value。
func (b *bucket[K, V]) set(k K, v V) {
	b.rw.Lock()
	defer b.rw.Unlock()
	b.m[k] = v
}

// del 删除 key。
func (b *bucket[K, V]) del(k K) {
	b.rw.Lock()
	defer b.rw.Unlock()
	delete(b.m, k)
}

// loadAndDelete 读取并删除 key，返回读取到的值和是否存在。
func (b *bucket[K, V]) loadAndDelete(k K) (V, bool) {
	b.rw.Lock()
	defer b.rw.Unlock()
	v, ok := b.m[k]
	delete(b.m, k)
	return v, ok
}

// loadAndDeleteIf 当 key 对应的值满足条件 f 时，读取并删除。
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

// getOrSet 读取 key，如果不存在则通过 f 创建并设置。
// 使用双重检查锁保证并发安全。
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

// getAndDo 查询 key 是否存在，如果存在则执行 do 函数。
// 返回 key 是否存在。
//
// 注意：do 函数在持有锁期间执行，必须快速完成且不能阻塞。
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

// getOrSetAndDo 查询 key 是否存在，如果不存在则通过 set 创建，
// 如果存在或创建成功，则执行 do 函数。
//
// 注意：set 和 do 函数在持有锁期间执行，必须快速完成且不能阻塞。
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

// swap 设置新值并返回旧值。
func (b *bucket[K, V]) swap(k K, v V) (old V, loaded bool) {
	b.rw.Lock()
	defer b.rw.Unlock()
	old, loaded = b.m[k]
	b.m[k] = v
	return
}

// compareAndSwap 当 key 存在且值等于 old 时，设置为 new。
func (b *bucket[K, V]) compareAndSwap(k K, old, new V, eq func(V, V) bool) bool {
	b.rw.Lock()
	defer b.rw.Unlock()
	if v, ok := b.m[k]; ok && eq(v, old) {
		b.m[k] = new
		return true
	}
	return false
}

// compareAndDelete 当 key 存在且值等于 old 时，删除 key。
func (b *bucket[K, V]) compareAndDelete(k K, old V, eq func(V, V) bool) bool {
	b.rw.Lock()
	defer b.rw.Unlock()
	if v, ok := b.m[k]; ok && eq(v, old) {
		delete(b.m, k)
		return true
	}
	return false
}

// filter 遍历 bucket，对每个 kv 执行 f，根据返回值决定是否删除和停止。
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

// iterate 遍历 bucket，对每个 kv 执行 f，当 f 返回 true 时停止。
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

// len 返回 bucket 中的元素数量。
func (b *bucket[K, V]) len() int {
	b.rw.RLock()
	defer b.rw.RUnlock()
	return len(b.m)
}

// zero 返回类型 T 的零值。
func zero[T any]() (t T) {
	return
}
