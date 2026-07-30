// Package evictor provides LRU-based object eviction functionality.
package evictor

import (
	"sync"
	"testing"
	"time"
)

func TestEvictor_New(t *testing.T) {
	t.Run("nil config uses default", func(t *testing.T) {
		e := New(nil)
		if e.maxObj != 0 || e.maxIdleTime != 0 || e.evictBatch != 64 {
			t.Errorf("default config: maxObj=%d, maxIdleTime=%v, evictBatch=%d, want 0, 0, 64",
				e.maxObj, e.maxIdleTime, e.evictBatch)
		}
	})

	t.Run("custom config", func(t *testing.T) {
		cfg := &Config{
			MaxObjects:  100,
			MaxIdleTime: time.Minute,
			EvictBatch:  32,
		}
		e := New(cfg)
		if e.maxObj != 100 || e.maxIdleTime != time.Minute || e.evictBatch != 32 {
			t.Errorf("custom config: maxObj=%d, maxIdleTime=%v, evictBatch=%d",
				e.maxObj, e.maxIdleTime, e.evictBatch)
		}
	})

	t.Run("initial state", func(t *testing.T) {
		e := New(nil)
		if e.Len() != 0 {
			t.Errorf("initial Len() = %d, want 0", e.Len())
		}
	})
}

func TestEvictor_DefaultConfig(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.MaxObjects != 0 {
		t.Errorf("DefaultConfig().MaxObjects = %d, want 0", cfg.MaxObjects)
	}
	if cfg.MaxIdleTime != 0 {
		t.Errorf("DefaultConfig().MaxIdleTime = %v, want 0", cfg.MaxIdleTime)
	}
	if cfg.EvictBatch != 64 {
		t.Errorf("DefaultConfig().EvictBatch = %d, want 64", cfg.EvictBatch)
	}
}

func TestEvictor_Add(t *testing.T) {
	e := New(nil)

	e.Add("key1")
	if e.Len() != 1 {
		t.Errorf("after Add() Len() = %d, want 1", e.Len())
	}

	e.Add("key2")
	e.Add("key3")
	if e.Len() != 3 {
		t.Errorf("after 3 Add() Len() = %d, want 3", e.Len())
	}
}

func TestEvictor_Add_Update(t *testing.T) {
	e := New(nil)

	e.Add("key1")
	e.Add("key2")
	e.Add("key3")

	// key1 is now at the back (least recently used)
	// Update key1 to move it to the front
	e.Add("key1")

	// Length should not change
	if e.Len() != 3 {
		t.Errorf("after update Len() = %d, want 3", e.Len())
	}

	// Verify order: front should be key1, back should be key2
	e.mu.Lock()
	front := e.ll.Front().Value.(*entry).key
	back := e.ll.Back().Value.(*entry).key
	e.mu.Unlock()

	if front != "key1" {
		t.Errorf("front = %s, want key1", front)
	}
	if back != "key2" {
		t.Errorf("back = %s, want key2", back)
	}
}

func TestEvictor_Remove(t *testing.T) {
	e := New(nil)

	e.Add("key1")
	e.Add("key2")
	e.Add("key3")

	e.Remove("key2")
	if e.Len() != 2 {
		t.Errorf("after Remove() Len() = %d, want 2", e.Len())
	}

	// Verify key2 is gone
	e.mu.Lock()
	_, exists := e.cache["key2"]
	e.mu.Unlock()
	if exists {
		t.Error("key2 should be removed from cache")
	}
}

func TestEvictor_Remove_NotExist(t *testing.T) {
	e := New(nil)

	e.Add("key1")

	// Remove non-existent key should not panic
	e.Remove("nonexistent")

	if e.Len() != 1 {
		t.Errorf("Len() = %d, want 1", e.Len())
	}
}

func TestEvictor_Eviction_ByCount(t *testing.T) {
	cfg := &Config{
		MaxObjects:  5,
		MaxIdleTime: 0, // disabled
		EvictBatch:  10,
	}
	e := New(cfg)

	// Add 8 objects
	for i := range 8 {
		e.Add(string(rune('a' + i)))
	}

	// Should evict 3 objects (8 - 5 = 3)
	evicted := e.Eviction()
	if len(evicted) != 3 {
		t.Errorf("evicted %d objects, want 3", len(evicted))
	}

	// Should evict oldest (a, b, c)
	expected := []string{"a", "b", "c"}
	for i, key := range expected {
		if evicted[i] != key {
			t.Errorf("evicted[%d] = %s, want %s", i, evicted[i], key)
		}
	}
}

func TestEvictor_Eviction_ByIdle(t *testing.T) {
	cfg := &Config{
		MaxObjects:  0, // disabled
		MaxIdleTime: 50 * time.Millisecond,
		EvictBatch:  10,
	}
	e := New(cfg)

	// Add objects
	e.Add("key1")
	e.Add("key2")

	// Wait for idle time to pass
	time.Sleep(60 * time.Millisecond)

	// Add a fresh object
	e.Add("key3")

	// Should evict key1 and key2 (idle), but not key3 (fresh)
	evicted := e.Eviction()
	if len(evicted) != 2 {
		t.Errorf("evicted %d objects, want 2", len(evicted))
	}

	// key1 and key2 should be evicted
	evictedSet := make(map[string]bool)
	for _, k := range evicted {
		evictedSet[k] = true
	}
	if !evictedSet["key1"] || !evictedSet["key2"] {
		t.Errorf("should evict key1 and key2, got %v", evicted)
	}
	if evictedSet["key3"] {
		t.Error("key3 should not be evicted")
	}
}

func TestEvictor_Eviction_Combined(t *testing.T) {
	cfg := &Config{
		MaxObjects:  5,
		MaxIdleTime: 50 * time.Millisecond,
		EvictBatch:  10,
	}
	e := New(cfg)

	// Add 3 objects
	for i := range 3 {
		e.Add(string(rune('a' + i)))
	}

	// Wait for idle
	time.Sleep(60 * time.Millisecond)

	// Count < MaxObjects, but idle time exceeded
	evicted := e.Eviction()
	if len(evicted) != 3 {
		t.Errorf("evicted %d objects, want 3 (all idle)", len(evicted))
	}
}

func TestEvictor_Eviction_Batch(t *testing.T) {
	cfg := &Config{
		MaxObjects:  0, // disabled
		MaxIdleTime: time.Nanosecond,
		EvictBatch:  3,
	}
	e := New(cfg)

	// Add 10 objects
	for i := range 10 {
		e.Add(string(rune('a' + i)))
	}

	// Wait for idle
	time.Sleep(time.Millisecond)

	// Should evict at most 3 (EvictBatch)
	evicted := e.Eviction()
	if len(evicted) != 3 {
		t.Errorf("evicted %d objects, want 3 (batch limit)", len(evicted))
	}
}

func TestEvictor_Eviction_Empty(t *testing.T) {
	e := New(&Config{MaxObjects: 10, EvictBatch: 10})

	evicted := e.Eviction()
	if evicted != nil {
		t.Errorf("Eviction() on empty = %v, want nil", evicted)
	}
}

func TestEvictor_Eviction_Order(t *testing.T) {
	cfg := &Config{
		MaxObjects:  3,
		MaxIdleTime: 0,
		EvictBatch:  10,
	}
	e := New(cfg)

	// Add objects in order
	e.Add("a")
	e.Add("b")
	e.Add("c")
	e.Add("d")
	e.Add("e")

	// Should evict oldest first (a, b)
	evicted := e.Eviction()
	if len(evicted) != 2 {
		t.Errorf("evicted %d objects, want 2", len(evicted))
	}

	// Order should be a, b (oldest to newest among evicted)
	if evicted[0] != "a" || evicted[1] != "b" {
		t.Errorf("eviction order = %v, want [a, b]", evicted)
	}
}

func TestEvictor_Len(t *testing.T) {
	e := New(nil)

	if e.Len() != 0 {
		t.Errorf("initial Len() = %d, want 0", e.Len())
	}

	e.Add("key1")
	e.Add("key2")
	if e.Len() != 2 {
		t.Errorf("after 2 Add() Len() = %d, want 2", e.Len())
	}

	e.Remove("key1")
	if e.Len() != 1 {
		t.Errorf("after Remove() Len() = %d, want 1", e.Len())
	}
}

func TestEvictor_LRU_Order(t *testing.T) {
	e := New(nil)

	// Add in order: a, b, c
	e.Add("a")
	e.Add("b")
	e.Add("c")

	// Access a -> moves to front
	e.Add("a")

	// Order should be: front=a, ..., back=b
	e.mu.Lock()
	front := e.ll.Front().Value.(*entry).key
	back := e.ll.Back().Value.(*entry).key
	e.mu.Unlock()

	if front != "a" {
		t.Errorf("front = %s, want a", front)
	}
	if back != "b" {
		t.Errorf("back = %s, want b", back)
	}
}

func TestEvictor_GetMaxObjects(t *testing.T) {
	cfg := &Config{MaxObjects: 100}
	e := New(cfg)

	if got := e.GetMaxObjects(); got != 100 {
		t.Errorf("GetMaxObjects() = %d, want 100", got)
	}
}

func TestEvictor_GetMaxIdleTime(t *testing.T) {
	cfg := &Config{MaxIdleTime: time.Hour}
	e := New(cfg)

	if got := e.GetMaxIdleTime(); got != time.Hour {
		t.Errorf("GetMaxIdleTime() = %v, want %v", got, time.Hour)
	}
}

func TestEvictor_GetEvictBatch(t *testing.T) {
	cfg := &Config{EvictBatch: 50}
	e := New(cfg)

	if got := e.GetEvictBatch(); got != 50 {
		t.Errorf("GetEvictBatch() = %d, want 50", got)
	}
}

func TestEvictor_SetMaxObjects(t *testing.T) {
	e := New(nil)

	e.SetMaxObjects(200)
	if got := e.GetMaxObjects(); got != 200 {
		t.Errorf("after SetMaxObjects(200), GetMaxObjects() = %d, want 200", got)
	}

	// Add objects and verify new limit takes effect
	for i := range 10 {
		e.Add(string(rune('a' + i)))
	}

	e.SetMaxObjects(5)
	evicted := e.Eviction()
	if len(evicted) != 5 {
		t.Errorf("evicted %d objects, want 5", len(evicted))
	}
}

func TestEvictor_SetMaxIdleTime(t *testing.T) {
	e := New(nil)

	e.SetMaxIdleTime(time.Hour)
	if got := e.GetMaxIdleTime(); got != time.Hour {
		t.Errorf("after SetMaxIdleTime, GetMaxIdleTime() = %v, want %v", got, time.Hour)
	}
}

func TestEvictor_SetEvictBatch(t *testing.T) {
	e := New(nil)

	e.SetEvictBatch(100)
	if got := e.GetEvictBatch(); got != 100 {
		t.Errorf("after SetEvictBatch(100), GetEvictBatch() = %d, want 100", got)
	}
}

func TestEvictor_Concurrent(t *testing.T) {
	e := New(&Config{
		MaxObjects:  50,
		MaxIdleTime: 10 * time.Millisecond,
		EvictBatch:  10,
	})

	var wg sync.WaitGroup

	// Writers
	wg.Add(10)
	for i := range 10 {
		go func(id int) {
			defer wg.Done()
			for j := range 100 {
				key := string(rune('a'+id)) + string(rune('0'+j%10)) //nolint:gosec // 测试用小整数，无溢出风险
				e.Add(key)
			}
		}(i)
	}

	// Removers
	wg.Add(5)
	for i := range 5 {
		go func(id int) {
			defer wg.Done()
			for j := range 50 {
				key := string(rune('a'+id)) + string(rune('0'+j%10)) //nolint:gosec // 测试用小整数，无溢出风险
				e.Remove(key)
			}
		}(i)
	}

	// Evictors
	wg.Add(3)
	for range 3 {
		go func() {
			defer wg.Done()
			for range 20 {
				e.Eviction()
				time.Sleep(time.Millisecond)
			}
		}()
	}

	// Readers
	wg.Add(3)
	for range 3 {
		go func() {
			defer wg.Done()
			for range 50 {
				e.Len()
				e.GetMaxObjects()
				e.GetMaxIdleTime()
			}
		}()
	}

	wg.Wait()
	// Test should complete without panic or deadlock
}

func TestEvictor_NoEviction_WhenDisabled(t *testing.T) {
	// Both MaxObjects and MaxIdleTime are 0 (disabled)
	cfg := &Config{
		MaxObjects:  0,
		MaxIdleTime: 0,
		EvictBatch:  10,
	}
	e := New(cfg)

	// Add many objects
	for i := range 100 {
		e.Add(string(rune('a' + i%26)))
	}

	// Should not evict anything
	evicted := e.Eviction()
	if len(evicted) != 0 {
		t.Errorf("evicted %d objects, want 0 (both disabled)", len(evicted))
	}
}

func TestEvictor_Eviction_StopsEarly(t *testing.T) {
	cfg := &Config{
		MaxObjects:  3,
		MaxIdleTime: 0,
		EvictBatch:  10,
	}
	e := New(cfg)

	// Add exactly 3 objects
	e.Add("a")
	e.Add("b")
	e.Add("c")

	// Should not evict anything (count <= MaxObjects)
	evicted := e.Eviction()
	if len(evicted) != 0 {
		t.Errorf("evicted %d objects, want 0", len(evicted))
	}
}

func TestEvictor_IdleEviction_FreshObject(t *testing.T) {
	cfg := &Config{
		MaxObjects:  0,
		MaxIdleTime: time.Hour, // very long
		EvictBatch:  10,
	}
	e := New(cfg)

	// Add fresh object
	e.Add("fresh")

	// Should not evict (not idle yet)
	evicted := e.Eviction()
	if len(evicted) != 0 {
		t.Errorf("evicted fresh object, want none")
	}
}

func TestEvictor_RemoveAndReAdd(t *testing.T) {
	cfg := &Config{
		MaxObjects:  5,
		MaxIdleTime: 0,
		EvictBatch:  10,
	}
	e := New(cfg)

	e.Add("a")
	e.Add("b")
	e.Add("c")

	e.Remove("b")
	if e.Len() != 2 {
		t.Errorf("after Remove Len() = %d, want 2", e.Len())
	}

	// Re-add b
	e.Add("b")
	if e.Len() != 3 {
		t.Errorf("after re-Add Len() = %d, want 3", e.Len())
	}

	// b should be at front now
	e.mu.Lock()
	front := e.ll.Front().Value.(*entry).key
	e.mu.Unlock()
	if front != "b" {
		t.Errorf("front = %s, want b", front)
	}
}
