package concurrenthashmap

import (
	"hash/fnv"
	"unsafe"
)

// StrKey 是字符串类型的 Key 实现，可以直接用字符串字面量赋值。
type StrKey string

// Hash 返回字符串的 FNV-1a 哈希值。
// 整个实现会被编译器内联展开，字符串到 []byte 的转换是零拷贝的，因此不产生堆分配。
func (s StrKey) Hash() uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(s))
	return h.Sum32()
}

// ConvertStrKeys 把 []string 就地重解释成 []StrKey，零拷贝、零分配。
//
// 返回的 slice 与入参**共享同一段底层数组**：改动任意一方另一方都会看到，
// 也不能假设入参之后可以被回收。只适合"马上拿去查表"这类短期用途。
func ConvertStrKeys(ids []string) []StrKey {
	return *(*[]StrKey)(unsafe.Pointer(&ids))
}

// Int64Key 是 int64 类型的 Key 实现。
type Int64Key int64

// Hash 返回 int64 的哈希值，使用 Thomas Wang 的整数混合函数。
// 之所以不直接返回原值：分片路由是 Hash() % bucketCount，
// 连续或有固定步长的 ID 直接取模会成片落在少数分片上，必须先做一次雪崩混合。
func (i Int64Key) Hash() uint32 {
	return uint32(hash64(int64(i)))
}

// Int32Key 是 int32 类型的 Key 实现。
type Int32Key int32

// Hash 返回 int32 的哈希值，使用 Bob Jenkins 的整数混合函数。理由同 Int64Key.Hash。
func (i Int32Key) Hash() uint32 {
	return uint32(hash32(int32(i)))
}

// UintKey 是 uint 类型的 Key 实现。
type UintKey uint

// Hash 返回 uint 的哈希值，按当前平台 uint 的宽度选用 64 位或 32 位混合函数。
func (i UintKey) Hash() uint32 {
	if unsafe.Sizeof(i) == 8 {
		return uint32(hash64(int64(i)))
	}
	return uint32(hash32(int32(i)))
}

// hash64 是 Thomas Wang 的 64 位整数哈希函数。
// https://gist.github.com/badboy/6267743
func hash64(ix int64) int32 {
	x := uint64(ix)
	x = (^x) + (x << 18)
	x = x ^ (x >> 31)
	x = x * 21
	x = x ^ (x >> 11)
	x = x + (x << 6)
	x = x ^ (x >> 22)
	return int32(x)
}

// hash32 是 Bob Jenkins 的 32 位整数哈希函数。
func hash32(ix int32) int32 {
	x := uint32(ix)
	x += ^(x << 15)
	x ^= x >> 10
	x += x << 3
	x ^= x >> 6
	x += ^(x << 11)
	x ^= x >> 16
	return int32(x)
}
