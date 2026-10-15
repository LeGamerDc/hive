package lru

import (
	"math/rand/v2"
	"slices"
	"testing"
)

func assertTypedStructure[K comparable, V any](t *testing.T, c *Cache[K, V]) {
	t.Helper()
	if c.root.next == nil || c.root.prev == nil || c.root.next.prev != &c.root || c.root.prev.next != &c.root {
		t.Fatal("broken sentinel links")
	}
	seen := make(map[K]bool, len(c.cache))
	for e := c.root.next; e != &c.root; e = e.next {
		if e == nil || e.next == nil || e.prev == nil || seen[e.key] || c.cache[e.key] != e || e.next.prev != e || e.prev.next != e {
			t.Fatal("map/list identity, cardinality or linkage mismatch")
		}
		seen[e.key] = true
	}
	if len(seen) != len(c.cache) {
		t.Fatal("map contains unreachable entries")
	}
}

func TestTypedCacheModel(t *testing.T) {
	for seed := uint64(0); seed < 4; seed++ {
		c := New[int, int]()
		model := map[int]int{}
		var newest []int
		rng := rand.New(rand.NewPCG(seed, 19))
		removeOrder := func(key int) {
			if i := slices.Index(newest, key); i >= 0 {
				newest = slices.Delete(newest, i, i+1)
			}
		}
		for step := range 2000 {
			key, value := rng.IntN(32), rng.IntN(1000)
			switch rng.IntN(5) {
			case 0:
				c.Set(key, value)
				model[key] = value
				removeOrder(key)
				newest = append([]int{key}, newest...)
			case 1:
				got, ok := c.Get(key)
				want, exists := model[key]
				if got != want || ok != exists {
					t.Fatalf("seed %d step %d: Get mismatch", seed, step)
				}
				if exists {
					removeOrder(key)
					newest = append([]int{key}, newest...)
				}
			case 2:
				c.Remove(key)
				delete(model, key)
				removeOrder(key)
			case 3:
				limit, visited := rng.IntN(5)+1, 0
				before := slices.Clone(newest)
				c.Evict(func(k, v int) (bool, bool) {
					if k != before[len(before)-1-visited] || v != model[k] {
						t.Fatal("Evict order/value mismatch")
					}
					visited++
					remove := v%2 == 0
					if remove {
						delete(model, k)
						removeOrder(k)
					}
					return remove, visited == limit
				})
			case 4:
				if step%17 == 0 {
					c.Reset()
					clear(model)
					newest = nil
				}
			}
			assertTypedStructure(t, c)
			var got []int
			c.Evict(func(k, _ int) (bool, bool) { got = append(got, k); return false, false })
			want := slices.Clone(newest)
			slices.Reverse(want)
			if !slices.Equal(got, want) || c.Len() != len(model) {
				t.Fatal("model recency or length mismatch")
			}
		}
	}
}

func TestTypedCacheRemovalDetachesReferences(t *testing.T) {
	c := New[string, *int]()
	for _, key := range []string{"oldest", "middle", "newest"} {
		c.Set(key, new(int))
	}
	removed := c.cache["middle"]
	c.Remove("middle")
	if removed.prev != nil || removed.next != nil {
		t.Fatal("removed entry retains links to live cache")
	}
	assertTypedStructure(t, c)
	evicted := c.cache["oldest"]
	c.Evict(func(key string, _ *int) (bool, bool) {
		if key != "oldest" {
			t.Fatal("wrong oldest entry")
		}
		return true, true
	})
	if evicted.prev != nil || evicted.next != nil {
		t.Fatal("evicted entry retains links to live cache")
	}
	assertTypedStructure(t, c)
	c.Reset()
	if len(c.cache) != 0 || c.root.next != &c.root || c.root.prev != &c.root || c.root.key != "" || c.root.value != nil {
		t.Fatal("Reset retains old entries through cache/sentinel")
	}
	c.Set("after-reset", new(int))
	c.Get("after-reset")
	c.Set("after-reset", new(int))
	assertTypedStructure(t, c)
	c.Remove("after-reset")
	assertTypedStructure(t, c)
}
