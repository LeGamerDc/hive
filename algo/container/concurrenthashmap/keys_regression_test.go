package concurrenthashmap

import (
	"fmt"
	"strings"
	"testing"
)

var strKeyHashTestSink uint32

func TestStrKeyCaseVariantsUseAllBuckets(t *testing.T) {
	const count = 16384
	for _, prefix := range []string{"", "game:"} {
		for _, buckets := range []int{64, 256} {
			t.Run(fmt.Sprintf("prefix=%q/buckets=%d", prefix, buckets), func(t *testing.T) {
				m := New[StrKey, int](buckets)
				keys := make([]StrKey, count)
				counts := make([]int, buckets)
				for mask := range count {
					letters := []byte("abcdefghijklmnop")
					for i := range letters {
						if mask&(1<<i) != 0 {
							letters[i] -= 'a' - 'A'
						}
					}
					key := StrKey(prefix + string(letters))
					keys[mask] = key
					counts[key.Hash()%uint32(buckets)]++
					m.Set(key, mask)
				}
				for bucket, n := range counts {
					if n == 0 || n > 2*count/buckets {
						t.Errorf("bucket %d received %d keys, mean=%d", bucket, n, count/buckets)
					}
				}
				for i, key := range keys {
					if got, ok := m.Get(key); !ok || got != i {
						t.Fatalf("key identity changed for %q: %d, %v", key, got, ok)
					}
				}
			})
		}
	}
}

func TestStrKeyHashNoAllocationAndBinaryKeys(t *testing.T) {
	m := New[StrKey, int](64)
	keys := []StrKey{"", "\x00", "a\x00b", "a", "节点", StrKey(strings.Repeat("x", 4096))}
	for i, key := range keys {
		m.Set(key, i)
		if allocations := testing.AllocsPerRun(1000, func() { strKeyHashTestSink = key.Hash() }); allocations != 0 {
			t.Errorf("Hash allocated %g times for %d-byte key", allocations, len(key))
		}
	}
	for i, key := range keys {
		if got, ok := m.Get(key); !ok || got != i {
			t.Errorf("Get(%q) = %d, %t", key, got, ok)
		}
	}
}
