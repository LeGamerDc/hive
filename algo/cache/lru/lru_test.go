package lru

import (
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
)

func TestCache_BasicOperations(t *testing.T) {
	c := New[string, int]()

	// Test Set and Get
	c.Set("a", 1)
	c.Set("b", 2)
	c.Set("c", 3)

	if v, ok := c.Get("a"); !ok || v != 1 {
		t.Errorf("Get(a) = %v, %v; want 1, true", v, ok)
	}
	if v, ok := c.Get("b"); !ok || v != 2 {
		t.Errorf("Get(b) = %v, %v; want 2, true", v, ok)
	}

	if c.Len() != 3 {
		t.Errorf("Len() = %d; want 3", c.Len())
	}

	if _, ok := c.Get("nonexistent"); ok {
		t.Error("Get(nonexistent) should return false")
	}

	// Test Update
	c.Set("a", 10)
	if v, ok := c.Get("a"); !ok || v != 10 {
		t.Errorf("Get(a) after update = %v, %v; want 10, true", v, ok)
	}
}

func TestCache_Remove(t *testing.T) {
	c := New[string, int]()
	c.Set("a", 1)
	c.Set("b", 2)

	c.Remove("a")
	if _, ok := c.Get("a"); ok {
		t.Error("Get(a) after Remove should return false")
	}
	if c.Len() != 1 {
		t.Errorf("Len() after Remove = %d; want 1", c.Len())
	}

	c.Remove("nonexistent")
}

func TestCache_Reset(t *testing.T) {
	c := New[string, int]()
	c.Set("a", 1)
	c.Set("b", 2)
	c.Set("c", 3)

	c.Reset()
	if c.Len() != 0 {
		t.Errorf("Len() after Reset = %d; want 0", c.Len())
	}
	if _, ok := c.Get("a"); ok {
		t.Error("Get(a) after Reset should return false")
	}
}

func TestCache_EvictOrder(t *testing.T) {
	c := New[string, int]()

	c.Set("a", 1)
	c.Set("b", 2)
	c.Set("c", 3)

	// Access a, making it most recently used
	c.Get("a")

	// Evict order should be: b, c, a (least recently used first)
	var evictOrder []string
	c.Evict(func(k string, v int) (evict, stop bool) {
		evictOrder = append(evictOrder, k)
		return false, false
	})

	expected := []string{"b", "c", "a"}
	if len(evictOrder) != len(expected) {
		t.Fatalf("Evict order length = %d; want %d", len(evictOrder), len(expected))
	}
	for i, k := range evictOrder {
		if k != expected[i] {
			t.Errorf("Evict order[%d] = %s; want %s", i, k, expected[i])
		}
	}
}

func TestCache_EvictSingle(t *testing.T) {
	c := New[string, int]()
	c.Set("a", 1)
	c.Set("b", 2)
	c.Set("c", 3)

	var removed string
	c.Evict(func(k string, v int) (evict, stop bool) {
		removed = k
		return true, true
	})

	if removed != "a" {
		t.Errorf("Removed key = %s; want a (least recently used)", removed)
	}
	if c.Len() != 2 {
		t.Errorf("Len() after Evict = %d; want 2", c.Len())
	}
	if _, ok := c.Get(removed); ok {
		t.Errorf("Get(%s) after Evict should return false", removed)
	}
}

func TestCache_EvictMultiple(t *testing.T) {
	c := New[string, int]()
	for i := 0; i < 10; i++ {
		c.Set(string(rune('a'+i)), i)
	}

	count := 0
	c.Evict(func(k string, v int) (evict, stop bool) {
		count++
		return true, count >= 5
	})

	if c.Len() != 5 {
		t.Errorf("Len() after Evict 5 = %d; want 5", c.Len())
	}
}

func TestCache_EvictSelective(t *testing.T) {
	c := New[string, int]()
	c.Set("a", 1)
	c.Set("b", 2)
	c.Set("c", 3)
	c.Set("d", 4)
	c.Set("e", 5)

	c.Evict(func(k string, v int) (evict, stop bool) {
		return v%2 == 0, false
	})

	if c.Len() != 3 {
		t.Errorf("Len() after selective Evict = %d; want 3", c.Len())
	}
	for _, k := range []string{"a", "c", "e"} {
		if _, ok := c.Get(k); !ok {
			t.Errorf("Get(%s) should still exist after selective Evict", k)
		}
	}
	for _, k := range []string{"b", "d"} {
		if _, ok := c.Get(k); ok {
			t.Errorf("Get(%s) should have been evicted", k)
		}
	}
}

func TestCache_EvictStopWithoutEvict(t *testing.T) {
	c := New[string, int]()
	c.Set("a", 1)
	c.Set("b", 2)
	c.Set("c", 3)

	visited := 0
	c.Evict(func(k string, v int) (evict, stop bool) {
		visited++
		return false, visited >= 2
	})

	if c.Len() != 3 {
		t.Errorf("Len() should remain 3; got %d", c.Len())
	}
	if visited != 2 {
		t.Errorf("visited = %d; want 2", visited)
	}
}

func TestCache_EvictAll(t *testing.T) {
	c := New[string, int]()
	for i := 0; i < 10; i++ {
		c.Set(string(rune('a'+i)), i)
	}

	c.Evict(func(k string, v int) (evict, stop bool) {
		return true, false
	})

	if c.Len() != 0 {
		t.Errorf("Len() after evict all = %d; want 0", c.Len())
	}
}

func TestCache_EmptyCache(t *testing.T) {
	c := New[string, int]()

	if c.Len() != 0 {
		t.Errorf("Len() of empty cache = %d; want 0", c.Len())
	}

	if _, ok := c.Get("any"); ok {
		t.Error("Get on empty cache should return false")
	}

	c.Evict(func(k string, v int) (evict, stop bool) {
		t.Error("Evict callback should not be called on empty cache")
		return false, false
	})

	c.Remove("any")
	c.Reset()
}

func TestCache_EvictThenSet(t *testing.T) {
	c := New[string, int]()
	c.Set("a", 1)
	c.Set("b", 2)

	c.Evict(func(k string, v int) (evict, stop bool) {
		return true, true
	})

	c.Set("a", 100)
	if v, ok := c.Get("a"); !ok || v != 100 {
		t.Errorf("Get(a) after re-set = %v, %v; want 100, true", v, ok)
	}
	if c.Len() != 2 {
		t.Errorf("Len() = %d; want 2", c.Len())
	}
}

// 并发测试

func TestCache_ConcurrentReadWrite(t *testing.T) {
	c := New[int, int]()
	var wg sync.WaitGroup
	const goroutines = 10
	const operations = 1000

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < operations; j++ {
				k := rand.IntN(100) //nolint:gosec // 测试数据生成，非加密用途
				c.Set(k, id*operations+j)
			}
		}(i)
	}

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < operations; j++ {
				k := rand.IntN(100) //nolint:gosec // 测试数据生成，非加密用途
				c.Get(k)
			}
		}()
	}

	wg.Wait()
}

func TestCache_ConcurrentEvict(t *testing.T) {
	c := New[int, int]()
	for i := 0; i < 100; i++ {
		c.Set(i, i)
	}

	var wg sync.WaitGroup
	const goroutines = 10

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				c.Evict(func(k int, v int) (evict, stop bool) {
					return true, true
				})
			}
		}()
	}

	wg.Wait()

	if n := c.Len(); n > 100 {
		t.Errorf("Len() = %d; should be <= 100", n)
	}
}

func TestCache_ConcurrentEvictWithSetGet(t *testing.T) {
	c := New[int, int]()
	for i := 0; i < 200; i++ {
		c.Set(i, i)
	}

	var wg sync.WaitGroup

	// Evict goroutines: 每次淘汰 5 个
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				count := 0
				c.Evict(func(k int, v int) (evict, stop bool) {
					count++
					return true, count >= 5
				})
			}
		}()
	}

	// Set goroutines: 持续写入新 key
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				c.Set(1000+id*200+j, j)
			}
		}(i)
	}

	// Get goroutines: 持续读取
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 500; j++ {
				c.Get(rand.IntN(2000)) //nolint:gosec // 测试数据生成，非加密用途
			}
		}()
	}

	wg.Wait()
}

func TestCache_ConcurrentAllOps(t *testing.T) {
	c := New[int, int]()
	for i := 0; i < 100; i++ {
		c.Set(i, i)
	}

	var wg sync.WaitGroup
	const goroutines = 5
	const ops = 500

	// Set
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < ops; j++ {
				c.Set(rand.IntN(200), id*ops+j) //nolint:gosec // 测试数据生成，非加密用途
			}
		}(i)
	}

	// Get
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < ops; j++ {
				c.Get(rand.IntN(200)) //nolint:gosec // 测试数据生成，非加密用途
			}
		}()
	}

	// Remove
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < ops; j++ {
				c.Remove(rand.IntN(200)) //nolint:gosec // 测试数据生成，非加密用途
			}
		}()
	}

	// Evict
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < ops/10; j++ {
				count := 0
				c.Evict(func(k int, v int) (evict, stop bool) {
					count++
					return rand.IntN(2) == 0, count >= 3 //nolint:gosec // 测试数据生成，非加密用途
				})
			}
		}()
	}

	// Len
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < ops; j++ {
				c.Len()
			}
		}()
	}

	// Reset (少量)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for j := 0; j < 5; j++ {
			c.Reset()
		}
	}()

	wg.Wait()
}

func TestCache_EvictConsistency(t *testing.T) {
	c := New[int, int]()

	const total = 1000
	for i := 0; i < total; i++ {
		c.Set(i, i*10)
	}

	var evicted atomic.Int64
	c.Evict(func(k int, v int) (evict, stop bool) {
		if v != k*10 {
			t.Errorf("key %d has value %d; want %d", k, v, k*10)
		}
		evicted.Add(1)
		return true, false
	})

	if evicted.Load() != total {
		t.Errorf("evicted %d items; want %d", evicted.Load(), total)
	}
	if c.Len() != 0 {
		t.Errorf("Len() after full evict = %d; want 0", c.Len())
	}
}

func TestCache_EvictPreservesNonEvicted(t *testing.T) {
	c := New[int, int]()
	for i := 0; i < 100; i++ {
		c.Set(i, i)
	}

	c.Evict(func(k int, v int) (evict, stop bool) {
		return k < 50, false
	})

	if c.Len() != 50 {
		t.Errorf("Len() = %d; want 50", c.Len())
	}
	for i := 50; i < 100; i++ {
		if v, ok := c.Get(i); !ok || v != i {
			t.Errorf("Get(%d) = %v, %v; want %d, true", i, v, ok, i)
		}
	}
	for i := 0; i < 50; i++ {
		if _, ok := c.Get(i); ok {
			t.Errorf("Get(%d) should return false after eviction", i)
		}
	}
}

// Benchmark

func BenchmarkCache_Set(b *testing.B) {
	c := New[int, struct{}]()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.Set(i%1000, struct{}{})
	}
}

func BenchmarkCache_Get(b *testing.B) {
	c := New[int, struct{}]()
	for i := 0; i < 1000; i++ {
		c.Set(i, struct{}{})
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.Get(i % 1000)
	}
}

func BenchmarkCache_ConcurrentSet(b *testing.B) {
	c := New[int, struct{}]()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			c.Set(i%1000, struct{}{})
			i++
		}
	})
}

func BenchmarkCache_ConcurrentGet(b *testing.B) {
	c := New[int, struct{}]()
	for i := 0; i < 1000; i++ {
		c.Set(i, struct{}{})
	}
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			c.Get(i % 1000)
			i++
		}
	})
}

func BenchmarkCache_ConcurrentMixed(b *testing.B) {
	c := New[int, struct{}]()
	for i := 0; i < 1000; i++ {
		c.Set(i, struct{}{})
	}
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			if i%10 < 8 {
				c.Get(i % 1000)
			} else {
				c.Set(i%1000, struct{}{})
			}
			i++
		}
	})
}
