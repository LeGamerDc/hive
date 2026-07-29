package concurrenthashmap

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
)

// === 基础操作测试 ===

func TestBasicGetSetDelete(t *testing.T) {
	m := New[StrKey, int](16)

	// Set and Get
	m.Set("key1", 100)
	v, ok := m.Get("key1")
	if !ok || v != 100 {
		t.Errorf("Get after Set: got (%v, %v), want (100, true)", v, ok)
	}

	// Delete
	m.Delete("key1")
	v, ok = m.Get("key1")
	if ok {
		t.Errorf("Get after Delete: got (%v, %v), want (_, false)", v, ok)
	}
}

func TestGetNonExistent(t *testing.T) {
	m := New[StrKey, int](16)
	v, ok := m.Get("nonexistent")
	if ok {
		t.Errorf("Get nonexistent: got (%v, %v), want (_, false)", v, ok)
	}
}

func TestSetOverwrite(t *testing.T) {
	m := New[StrKey, int](16)
	m.Set("key", 1)
	m.Set("key", 2)
	v, ok := m.Get("key")
	if !ok || v != 2 {
		t.Errorf("Get after overwrite: got (%v, %v), want (2, true)", v, ok)
	}
}

func TestDeleteNonExistent(t *testing.T) {
	m := New[StrKey, int](16)
	// Should not panic
	m.Delete("nonexistent")
}

// === Load-And-Delete 测试 ===

func TestLoadAndDelete(t *testing.T) {
	m := New[StrKey, int](16)
	m.Set("key", 42)

	v, ok := m.LoadAndDelete("key")
	if !ok || v != 42 {
		t.Errorf("LoadAndDelete: got (%v, %v), want (42, true)", v, ok)
	}

	// Should be deleted
	_, ok = m.Get("key")
	if ok {
		t.Error("Key should be deleted after LoadAndDelete")
	}
}

func TestLoadAndDeleteNonExistent(t *testing.T) {
	m := New[StrKey, int](16)
	v, ok := m.LoadAndDelete("nonexistent")
	if ok {
		t.Errorf("LoadAndDelete nonexistent: got (%v, %v), want (_, false)", v, ok)
	}
}

func TestLoadAndDeleteIf_Match(t *testing.T) {
	m := New[StrKey, int](16)
	m.Set("key", 42)

	v, ok := m.LoadAndDeleteIf("key", func(v int) bool { return v > 40 })
	if !ok || v != 42 {
		t.Errorf("LoadAndDeleteIf match: got (%v, %v), want (42, true)", v, ok)
	}

	_, ok = m.Get("key")
	if ok {
		t.Error("Key should be deleted when condition matches")
	}
}

func TestLoadAndDeleteIf_NoMatch(t *testing.T) {
	m := New[StrKey, int](16)
	m.Set("key", 42)

	v, ok := m.LoadAndDeleteIf("key", func(v int) bool { return v > 100 })
	if ok {
		t.Errorf("LoadAndDeleteIf no match: got (%v, %v), want (_, false)", v, ok)
	}

	// Should NOT be deleted
	_, ok = m.Get("key")
	if !ok {
		t.Error("Key should NOT be deleted when condition doesn't match")
	}
}

func TestLoadAndDeleteAll(t *testing.T) {
	m := New[StrKey, int](16)
	m.Set("a", 1)
	m.Set("b", 2)
	m.Set("c", 3)

	result := m.LoadAndDeleteAll()
	if len(result) != 3 {
		t.Errorf("LoadAndDeleteAll: got %d items, want 3", len(result))
	}
	if result["a"] != 1 || result["b"] != 2 || result["c"] != 3 {
		t.Errorf("LoadAndDeleteAll: values mismatch, got %v", result)
	}

	// Should be empty
	if m.Len() != 0 {
		t.Errorf("Map should be empty after LoadAndDeleteAll, got %d", m.Len())
	}
}

// === Get-Or-Set 测试 ===

func TestGetOrSet_Get(t *testing.T) {
	m := New[StrKey, int](16)
	m.Set("key", 100)

	called := false
	v, found := m.GetOrSet("key", func() int {
		called = true
		return 200
	})

	if !found || v != 100 {
		t.Errorf("GetOrSet existing: got (%v, %v), want (100, true)", v, found)
	}
	if called {
		t.Error("Factory should not be called when key exists")
	}
}

func TestGetOrSet_Set(t *testing.T) {
	m := New[StrKey, int](16)

	called := false
	v, found := m.GetOrSet("key", func() int {
		called = true
		return 200
	})

	if found || v != 200 {
		t.Errorf("GetOrSet new: got (%v, %v), want (200, false)", v, found)
	}
	if !called {
		t.Error("Factory should be called when key doesn't exist")
	}

	// Verify it's stored
	v, ok := m.Get("key")
	if !ok || v != 200 {
		t.Errorf("Get after GetOrSet: got (%v, %v), want (200, true)", v, ok)
	}
}

func TestGetOrSet_DoubleCheck(t *testing.T) {
	m := New[StrKey, int](64)
	const key StrKey = "key"

	var callCount atomic.Int32
	var wg sync.WaitGroup

	// Many goroutines trying to GetOrSet the same key
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m.GetOrSet(key, func() int {
				callCount.Add(1)
				return 42
			})
		}()
	}
	wg.Wait()

	// Factory should be called exactly once
	if callCount.Load() != 1 {
		t.Errorf("Factory called %d times, want 1", callCount.Load())
	}
}

func TestGetAndDo_Existing(t *testing.T) {
	m := New[StrKey, int](16)
	m.Set("key", 42)

	var captured int
	ok := m.GetAndDo("key", func(v int) {
		captured = v
	})

	if !ok {
		t.Error("GetAndDo should return true for existing key")
	}
	if captured != 42 {
		t.Errorf("GetAndDo captured %d, want 42", captured)
	}
}

func TestGetAndDo_NonExistent(t *testing.T) {
	m := New[StrKey, int](16)

	called := false
	ok := m.GetAndDo("key", func(v int) {
		called = true
	})

	if ok {
		t.Error("GetAndDo should return false for non-existent key")
	}
	if called {
		t.Error("Do should not be called for non-existent key")
	}
}

func TestGetOrSetAndDo_Existing(t *testing.T) {
	m := New[StrKey, int](16)
	m.Set("key", 42)

	setCalled := false
	var captured int
	ok := m.GetOrSetAndDo("key",
		func() (int, bool) {
			setCalled = true
			return 100, true
		},
		func(v int) {
			captured = v
		})

	if !ok {
		t.Error("GetOrSetAndDo should return true")
	}
	if setCalled {
		t.Error("Set should not be called when key exists")
	}
	if captured != 42 {
		t.Errorf("Do captured %d, want 42", captured)
	}
}

func TestGetOrSetAndDo_Create(t *testing.T) {
	m := New[StrKey, int](16)

	setCalled := false
	var captured int
	ok := m.GetOrSetAndDo("key",
		func() (int, bool) {
			setCalled = true
			return 100, true
		},
		func(v int) {
			captured = v
		})

	if !ok {
		t.Error("GetOrSetAndDo should return true")
	}
	if !setCalled {
		t.Error("Set should be called when key doesn't exist")
	}
	if captured != 100 {
		t.Errorf("Do captured %d, want 100", captured)
	}

	// Verify stored
	v, _ := m.Get("key")
	if v != 100 {
		t.Errorf("Stored value %d, want 100", v)
	}
}

func TestGetOrSetAndDo_CreateFail(t *testing.T) {
	m := New[StrKey, int](16)

	doCalled := false
	ok := m.GetOrSetAndDo("key",
		func() (int, bool) {
			return 0, false // 创建失败
		},
		func(v int) {
			doCalled = true
		})

	if ok {
		t.Error("GetOrSetAndDo should return false when create fails")
	}
	if doCalled {
		t.Error("Do should not be called when create fails")
	}
	if m.Len() != 0 {
		t.Error("Key should not be stored when create fails")
	}
}

// === Swap / CAS 测试 ===

func TestSwap_Existing(t *testing.T) {
	m := New[StrKey, int](16)
	m.Set("key", 1)

	old, loaded := m.Swap("key", 2)
	if !loaded || old != 1 {
		t.Errorf("Swap existing: got (%v, %v), want (1, true)", old, loaded)
	}

	v, _ := m.Get("key")
	if v != 2 {
		t.Errorf("Value after swap: got %d, want 2", v)
	}
}

func TestSwap_New(t *testing.T) {
	m := New[StrKey, int](16)

	old, loaded := m.Swap("key", 42)
	if loaded {
		t.Errorf("Swap new: got (%v, %v), want (_, false)", old, loaded)
	}

	v, ok := m.Get("key")
	if !ok || v != 42 {
		t.Errorf("Get after swap: got (%v, %v), want (42, true)", v, ok)
	}
}

func TestCompareAndSwap_Match(t *testing.T) {
	m := New[StrKey, int](16, WithEqualFunc[StrKey, int](func(a, b int) bool { return a == b }))
	m.Set("key", 1)

	ok := m.CompareAndSwap("key", 1, 2)
	if !ok {
		t.Error("CompareAndSwap should succeed when value matches")
	}

	v, _ := m.Get("key")
	if v != 2 {
		t.Errorf("Value after CAS: got %d, want 2", v)
	}
}

func TestCompareAndSwap_NoMatch(t *testing.T) {
	m := New[StrKey, int](16, WithEqualFunc[StrKey, int](func(a, b int) bool { return a == b }))
	m.Set("key", 1)

	ok := m.CompareAndSwap("key", 999, 2)
	if ok {
		t.Error("CompareAndSwap should fail when value doesn't match")
	}

	v, _ := m.Get("key")
	if v != 1 {
		t.Errorf("Value should be unchanged: got %d, want 1", v)
	}
}

func TestCompareAndSwap_NotExist(t *testing.T) {
	m := New[StrKey, int](16, WithEqualFunc[StrKey, int](func(a, b int) bool { return a == b }))

	ok := m.CompareAndSwap("key", 1, 2)
	if ok {
		t.Error("CompareAndSwap should fail when key doesn't exist")
	}
}

func TestCompareAndSwap_NoEqualFunc(t *testing.T) {
	m := New[StrKey, int](16) // 没有设置 equalFunc
	m.Set("key", 1)

	ok := m.CompareAndSwap("key", 1, 2)
	if ok {
		t.Error("CompareAndSwap should fail without equalFunc")
	}
}

func TestCompareAndDelete_Match(t *testing.T) {
	m := New[StrKey, int](16, WithEqualFunc[StrKey, int](func(a, b int) bool { return a == b }))
	m.Set("key", 42)

	ok := m.CompareAndDelete("key", 42)
	if !ok {
		t.Error("CompareAndDelete should succeed when value matches")
	}

	_, exists := m.Get("key")
	if exists {
		t.Error("Key should be deleted")
	}
}

func TestCompareAndDelete_NoMatch(t *testing.T) {
	m := New[StrKey, int](16, WithEqualFunc[StrKey, int](func(a, b int) bool { return a == b }))
	m.Set("key", 42)

	ok := m.CompareAndDelete("key", 999)
	if ok {
		t.Error("CompareAndDelete should fail when value doesn't match")
	}

	_, exists := m.Get("key")
	if !exists {
		t.Error("Key should NOT be deleted")
	}
}

// === 遍历测试 ===

func TestIterate(t *testing.T) {
	m := New[StrKey, int](16)
	m.Set("a", 1)
	m.Set("b", 2)
	m.Set("c", 3)

	collected := make(map[StrKey]int)
	m.Iterate(func(k StrKey, v int) bool {
		collected[k] = v
		return false
	})

	if len(collected) != 3 {
		t.Errorf("Iterate collected %d items, want 3", len(collected))
	}
	if collected["a"] != 1 || collected["b"] != 2 || collected["c"] != 3 {
		t.Errorf("Iterate collected wrong values: %v", collected)
	}
}

func TestIterate_EarlyStop(t *testing.T) {
	m := New[StrKey, int](16)
	for i := 0; i < 100; i++ {
		m.Set(StrKey(fmt.Sprintf("key%d", i)), i)
	}

	count := 0
	m.Iterate(func(k StrKey, v int) bool {
		count++
		return count >= 10 // Stop after 10
	})

	if count != 10 {
		t.Errorf("Iterate should stop after 10, got %d", count)
	}
}

func TestIterateBucket(t *testing.T) {
	m := New[StrKey, int](4)
	m.Set("a", 1)
	m.Set("b", 2)
	m.Set("c", 3)
	m.Set("d", 4)

	total := 0
	for i := 0; i < m.BucketCount(); i++ {
		m.IterateBucket(i, func(k StrKey, v int) bool {
			total += v
			return false
		})
	}

	if total != 10 { // 1+2+3+4
		t.Errorf("IterateBucket total %d, want 10", total)
	}
}

func TestFilter_RemoveSome(t *testing.T) {
	m := New[StrKey, int](16)
	m.Set("a", 1)
	m.Set("b", 2)
	m.Set("c", 3)
	m.Set("d", 4)

	// Remove even values
	m.Filter(func(k StrKey, v int) (remove, stop bool) {
		return v%2 == 0, false
	})

	if m.Len() != 2 {
		t.Errorf("After filter: got %d items, want 2", m.Len())
	}

	v1, ok1 := m.Get("a")
	v3, ok3 := m.Get("c")
	if !ok1 || v1 != 1 || !ok3 || v3 != 3 {
		t.Error("Odd values should remain")
	}

	_, ok2 := m.Get("b")
	_, ok4 := m.Get("d")
	if ok2 || ok4 {
		t.Error("Even values should be removed")
	}
}

func TestFilter_RemoveAll(t *testing.T) {
	m := New[StrKey, int](16)
	m.Set("a", 1)
	m.Set("b", 2)

	m.Filter(func(k StrKey, v int) (remove, stop bool) {
		return true, false
	})

	if m.Len() != 0 {
		t.Errorf("After filter all: got %d items, want 0", m.Len())
	}
}

func TestFilter_EarlyStop(t *testing.T) {
	m := New[StrKey, int](1) // 单 bucket 便于测试
	m.Set("a", 1)
	m.Set("b", 2)
	m.Set("c", 3)

	count := 0
	m.Filter(func(k StrKey, v int) (remove, stop bool) {
		count++
		return false, count >= 2
	})

	if count != 2 {
		t.Errorf("Filter should stop after 2, got %d", count)
	}
}

// === 并发安全测试 ===

func TestConcurrentReadWrite(t *testing.T) {
	m := New[Int64Key, int](64)
	const numGoroutines = 100
	const numOps = 1000

	var wg sync.WaitGroup
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < numOps; j++ {
				key := Int64Key(j % 100)
				switch j % 3 {
				case 0:
					m.Set(key, id*1000+j)
				case 1:
					m.Get(key)
				case 2:
					m.Delete(key)
				}
			}
		}(i)
	}
	wg.Wait()

	// No panic means success
}

func TestConcurrentGetOrSet(t *testing.T) {
	m := New[StrKey, *int](64)
	const key StrKey = "singleton"

	var createCount atomic.Int32
	var wg sync.WaitGroup

	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m.GetOrSet(key, func() *int {
				createCount.Add(1)
				v := 42
				return &v
			})
		}()
	}
	wg.Wait()

	// Should create exactly once
	if createCount.Load() != 1 {
		t.Errorf("Created %d times, want 1", createCount.Load())
	}
}

func TestConcurrentSwap(t *testing.T) {
	m := New[StrKey, int](64)
	const key StrKey = "counter"
	m.Set(key, 0)

	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(val int) {
			defer wg.Done()
			m.Swap(key, val)
		}(i)
	}
	wg.Wait()

	// Value should be one of 0-99
	v, ok := m.Get(key)
	if !ok {
		t.Error("Key should exist")
	}
	if v < 0 || v > 99 {
		t.Errorf("Value %d out of expected range [0, 99]", v)
	}
}

// === Key 类型测试 ===

func TestStrKey_Hash(t *testing.T) {
	// Different strings should (usually) have different hashes
	h1 := StrKey("hello").Hash()
	h2 := StrKey("world").Hash()
	h3 := StrKey("hello").Hash() // Same string

	if h1 == h2 {
		t.Log("Warning: hash collision (unlikely but possible)")
	}
	if h1 != h3 {
		t.Error("Same string should have same hash")
	}
}

func TestInt64Key_Hash(t *testing.T) {
	h1 := Int64Key(12345).Hash()
	h2 := Int64Key(12346).Hash()
	h3 := Int64Key(12345).Hash()

	if h1 == h2 {
		t.Log("Warning: hash collision")
	}
	if h1 != h3 {
		t.Error("Same int64 should have same hash")
	}
}

func TestInt32Key_Hash(t *testing.T) {
	h1 := Int32Key(12345).Hash()
	h2 := Int32Key(12346).Hash()
	h3 := Int32Key(12345).Hash()

	if h1 == h2 {
		t.Log("Warning: hash collision")
	}
	if h1 != h3 {
		t.Error("Same int32 should have same hash")
	}
}

// === 边界条件测试 ===

func TestEmptyMap(t *testing.T) {
	m := New[StrKey, int](16)

	if m.Len() != 0 {
		t.Errorf("Empty map len: got %d, want 0", m.Len())
	}

	_, ok := m.Get("any")
	if ok {
		t.Error("Get on empty map should return false")
	}

	// These should not panic
	m.Delete("any")
	m.Iterate(func(k StrKey, v int) bool { return false })
	m.Filter(func(k StrKey, v int) (bool, bool) { return true, false })

	result := m.LoadAndDeleteAll()
	if len(result) != 0 {
		t.Error("LoadAndDeleteAll on empty map should return empty")
	}
}

func TestLargeDataset(t *testing.T) {
	m := New[Int64Key, int](256)
	const n = 100000

	// Insert
	for i := 0; i < n; i++ {
		m.Set(Int64Key(i), i)
	}

	if m.Len() != n {
		t.Errorf("Len after insert: got %d, want %d", m.Len(), n)
	}

	// Verify some
	for i := 0; i < n; i += 1000 {
		v, ok := m.Get(Int64Key(i))
		if !ok || v != i {
			t.Errorf("Get(%d): got (%d, %v), want (%d, true)", i, v, ok, i)
		}
	}

	// Delete half
	for i := 0; i < n; i += 2 {
		m.Delete(Int64Key(i))
	}

	if m.Len() != n/2 {
		t.Errorf("Len after delete half: got %d, want %d", m.Len(), n/2)
	}
}

func TestBucketCount(t *testing.T) {
	m := New[StrKey, int](32)
	if m.BucketCount() != 32 {
		t.Errorf("BucketCount: got %d, want 32", m.BucketCount())
	}
}

func TestDefaultBucketCount(t *testing.T) {
	m := New[StrKey, int](0) // 传入 0
	if m.BucketCount() != 64 {
		t.Errorf("Default BucketCount: got %d, want 64", m.BucketCount())
	}
}
