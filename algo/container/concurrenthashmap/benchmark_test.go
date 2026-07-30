package concurrenthashmap

import (
	"fmt"
	"math/rand"
	"runtime"
	"sync"
	"testing"
)

// === 单操作基准测试 ===

func BenchmarkGet(b *testing.B) {
	m := New[Int64Key, int](64)
	for i := 0; i < 10000; i++ {
		m.Set(Int64Key(i), i)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m.Get(Int64Key(i % 10000))
	}
}

func BenchmarkSet(b *testing.B) {
	m := New[Int64Key, int](64)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m.Set(Int64Key(i%10000), i)
	}
}

func BenchmarkGetOrSet_Hit(b *testing.B) {
	m := New[Int64Key, int](64)
	for i := 0; i < 10000; i++ {
		m.Set(Int64Key(i), i)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m.GetOrSet(Int64Key(i%10000), func() int { return i })
	}
}

func BenchmarkGetOrSet_Miss(b *testing.B) {
	m := New[Int64Key, int](64)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m.GetOrSet(Int64Key(i), func() int { return i })
	}
}

func BenchmarkDelete(b *testing.B) {
	m := New[Int64Key, int](64)
	for i := 0; i < b.N; i++ {
		m.Set(Int64Key(i), i)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m.Delete(Int64Key(i))
	}
}

func BenchmarkSwap(b *testing.B) {
	m := New[Int64Key, int](64)
	for i := 0; i < 10000; i++ {
		m.Set(Int64Key(i), i)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m.Swap(Int64Key(i%10000), i)
	}
}

// === 并发基准测试 ===

// runParallelN 用恰好 goroutines 个 goroutine 平分 b.N 次操作，并把 [0, b.N)
// 中互不重复的全局操作序号传给 fn。
// testing.B.RunParallel 的并发度由 GOMAXPROCS 决定，不能用子基准名称里的参数控制。
func runParallelN(b *testing.B, goroutines int, fn func(operation int)) {
	b.Helper()
	runParallelOperations(b.N, goroutines, fn)
}

func runParallelOperations(total, goroutines int, fn func(operation int)) {
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for worker := 0; worker < goroutines; worker++ {
		worker := worker
		count := total / goroutines
		if worker < total%goroutines {
			count++
		}
		go func() {
			defer wg.Done()
			for i := 0; i < count; i++ {
				fn(i*goroutines + worker)
			}
		}()
	}
	wg.Wait()
}

func TestRunParallelOperationsCoversEveryIndexOnce(t *testing.T) {
	const (
		operations = 100
		goroutines = 64
	)

	seen := make([]int, operations)
	var mu sync.Mutex
	runParallelOperations(operations, goroutines, func(operation int) {
		mu.Lock()
		seen[operation]++
		mu.Unlock()
	})

	for operation, count := range seen {
		if count != 1 {
			t.Fatalf("operation %d ran %d times, want exactly once", operation, count)
		}
	}
}

func BenchmarkConcurrentRead(b *testing.B) {
	for _, buckets := range []int{16, 64, 256} {
		for _, goroutines := range []int{1, 4, 16, 64} {
			name := fmt.Sprintf("buckets=%d/goroutines=%d", buckets, goroutines)
			b.Run(name, func(b *testing.B) {
				m := New[Int64Key, int](buckets)
				for i := 0; i < 10000; i++ {
					m.Set(Int64Key(i), i)
				}

				b.ResetTimer()
				runParallelN(b, goroutines, func(i int) {
					m.Get(Int64Key(i % 10000))
				})
			})
		}
	}
}

func BenchmarkConcurrentWrite(b *testing.B) {
	for _, buckets := range []int{16, 64, 256} {
		for _, goroutines := range []int{1, 4, 16, 64} {
			name := fmt.Sprintf("buckets=%d/goroutines=%d", buckets, goroutines)
			b.Run(name, func(b *testing.B) {
				m := New[Int64Key, int](buckets)

				b.ResetTimer()
				runParallelN(b, goroutines, func(i int) {
					m.Set(Int64Key(i%10000), i)
				})
			})
		}
	}
}

func BenchmarkConcurrentMixed(b *testing.B) {
	// 80% read, 20% write
	for _, buckets := range []int{16, 64, 256} {
		for _, goroutines := range []int{1, 4, 16, 64} {
			name := fmt.Sprintf("buckets=%d/goroutines=%d", buckets, goroutines)
			b.Run(name, func(b *testing.B) {
				m := New[Int64Key, int](buckets)
				for i := 0; i < 10000; i++ {
					m.Set(Int64Key(i), i)
				}

				b.ResetTimer()
				runParallelN(b, goroutines, func(i int) {
					key := Int64Key(i % 10000)
					if i%5 == 0 { // 20% write
						m.Set(key, i)
					} else { // 80% read
						m.Get(key)
					}
				})
			})
		}
	}
}

// === 与 sync.Map 对比 ===

func BenchmarkVsSyncMap_Read(b *testing.B) {
	const numKeys = 10000

	b.Run("ConcurrentHashMap", func(b *testing.B) {
		m := New[Int64Key, int](37)
		for i := 0; i < numKeys; i++ {
			m.Set(Int64Key(i), i)
		}

		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			i := 0
			for pb.Next() {
				m.Get(Int64Key(i % numKeys))
				i++
			}
		})
	})

	b.Run("sync.Map", func(b *testing.B) {
		var m sync.Map
		for i := 0; i < numKeys; i++ {
			m.Store(int64(i), i)
		}

		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			i := 0
			for pb.Next() {
				m.Load(int64(i % numKeys))
				i++
			}
		})
	})
}

func BenchmarkVsSyncMap_Write(b *testing.B) {
	const numKeys = 10000

	b.Run("ConcurrentHashMap", func(b *testing.B) {
		m := New[Int64Key, int](37)

		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			i := 0
			for pb.Next() {
				m.Set(Int64Key(i%numKeys), i)
				i++
			}
		})
	})

	b.Run("sync.Map", func(b *testing.B) {
		var m sync.Map

		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			i := 0
			for pb.Next() {
				m.Store(int64(i%numKeys), i)
				i++
			}
		})
	})
}

func BenchmarkVsSyncMap_Mixed(b *testing.B) {
	const numKeys = 10000
	// 80% read, 20% write

	b.Run("ConcurrentHashMap", func(b *testing.B) {
		m := New[Int64Key, int](37)
		for i := 0; i < numKeys; i++ {
			m.Set(Int64Key(i), i)
		}

		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			i := 0
			for pb.Next() {
				key := Int64Key(i % numKeys)
				if i%5 == 0 {
					m.Set(key, i)
				} else {
					m.Get(key)
				}
				i++
			}
		})
	})

	b.Run("sync.Map", func(b *testing.B) {
		var m sync.Map
		for i := 0; i < numKeys; i++ {
			m.Store(int64(i), i)
		}

		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			i := 0
			for pb.Next() {
				key := int64(i % numKeys)
				if i%5 == 0 {
					m.Store(key, i)
				} else {
					m.Load(key)
				}
				i++
			}
		})
	})
}

func BenchmarkVsSyncMap_GetOrSet(b *testing.B) {
	const numKeys = 10000

	b.Run("ConcurrentHashMap", func(b *testing.B) {
		m := New[Int64Key, int](37)

		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			i := 0
			for pb.Next() {
				m.GetOrSet(Int64Key(i%numKeys), func() int { return i })
				i++
			}
		})
	})

	b.Run("sync.Map", func(b *testing.B) {
		var m sync.Map

		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			i := 0
			for pb.Next() {
				m.LoadOrStore(int64(i%numKeys), i)
				i++
			}
		})
	})
}

// === 不同数据规模测试 ===

func BenchmarkScaleDataSize(b *testing.B) {
	for _, size := range []int{1000, 10000, 100000} {
		b.Run(fmt.Sprintf("size=%d", size), func(b *testing.B) {
			m := New[Int64Key, int](37)
			for i := 0; i < size; i++ {
				m.Set(Int64Key(i), i)
			}

			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					key := Int64Key(i % size)
					if i%5 == 0 {
						m.Set(key, i)
					} else {
						m.Get(key)
					}
					i++
				}
			})
		})
	}
}

// === 高争用场景 ===

func BenchmarkHighContention(b *testing.B) {
	// 所有 goroutine 争抢少量 key
	for _, numKeys := range []int{1, 10, 100} {
		b.Run(fmt.Sprintf("keys=%d", numKeys), func(b *testing.B) {
			m := New[Int64Key, int](37)
			for i := 0; i < numKeys; i++ {
				m.Set(Int64Key(i), i)
			}

			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					key := Int64Key(i % numKeys)
					if i%2 == 0 {
						m.Set(key, i)
					} else {
						m.Get(key)
					}
					i++
				}
			})
		})
	}
}

// === 分片数量对比 ===

func BenchmarkBucketCount(b *testing.B) {
	procs := runtime.GOMAXPROCS(0)
	for _, buckets := range []int{procs + 1, procs*4 + 1, procs*16 + 1, procs*64 + 1} {
		b.Run(fmt.Sprintf("buckets=%d", buckets), func(b *testing.B) {
			m := New[Int64Key, int](buckets)
			for i := 0; i < 10000; i++ {
				m.Set(Int64Key(i), i)
			}

			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					key := Int64Key(i % 10000)
					if i%5 == 0 {
						m.Set(key, i)
					} else {
						m.Get(key)
					}
					i++
				}
			})
		})
	}
}

// === Hash 分布测试 ===

func BenchmarkHashDistribution(b *testing.B) {
	// 测试 hash 是否均匀分布
	b.Run("StrKey", func(b *testing.B) {
		m := New[StrKey, int](37)
		keys := make([]StrKey, 10000)
		for i := 0; i < 10000; i++ {
			keys[i] = StrKey(fmt.Sprintf("key-%d-%d", i, rand.Int())) //nolint:gosec // 基准测试数据生成，非加密用途
		}

		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			m.Set(keys[i%10000], i)
		}
	})

	b.Run("Int64Key", func(b *testing.B) {
		m := New[Int64Key, int](37)

		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			m.Set(Int64Key(i), i)
		}
	})

	b.Run("Int64Key_Sequential", func(b *testing.B) {
		// 顺序 key，测试 hash 函数对顺序输入的分散能力
		m := New[Int64Key, int](37)

		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			m.Set(Int64Key(i*1000), i)
		}
	})
}
