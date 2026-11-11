package worker3_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/provider"
	"github.com/legamerdc/hive/standards/worker"
	"github.com/legamerdc/hive/standards/worker3"
)

// 这些基准通过 provider.WorkerManagerI 对比各个 WorkerManager 实现，不经过 gRPC 与 dispatcher：
//
//	go test -run '^$' -bench . -benchmem ./standards/worker3/
//
// 端到端的基准在 tests/benchmark。

type benchObject struct{}

func (benchObject) Tick(int64, int64) error                              { return nil }
func (benchObject) Destroy(string, string, core.CloseReason) error       { return nil }
func (benchObject) OnConnect(core.ServerStream) core.ObjectStreamHandler { return nil }

type benchMO struct{ key core.ObjectKey }

var benchDone = func() <-chan struct{} { c := make(chan struct{}); close(c); return c }()

func (m *benchMO) Key() core.ObjectKey                          { return m.key }
func (m *benchMO) Object() core.ObjectI                         { return benchObject{} }
func (m *benchMO) Init() error                                  { return nil }
func (m *benchMO) Tick(int64, int64)                            {}
func (m *benchMO) CloseRequested() (core.CloseReason, bool)     { return 0, false }
func (m *benchMO) Activity() core.Activity                      { return core.Activity{} }
func (m *benchMO) BeginDestroy(context.Context) <-chan struct{} { return benchDone }
func (m *benchMO) Destroy(core.CloseReason) error               { return nil }

var benchFactory = core.ManagedObjectFactoryFunc(func(k core.ObjectKey) core.ManagedObjectI { return &benchMO{key: k} })

type benchImpl struct {
	name string
	new  func(adjust func(*worker3.Config)) provider.WorkerManagerI
}

var benchImpls = []benchImpl{
	{"worker", func(func(*worker3.Config)) provider.WorkerManagerI {
		c := worker.DefaultConfig()
		c.ObjectFactory = benchFactory
		return worker.New(c)
	}},
	{"worker3", func(adjust func(*worker3.Config)) provider.WorkerManagerI {
		return worker3.New(benchFactory, func(c *worker3.Config) { c.StuckThreshold = 0 }, adjust)
	}},
}

func benchKey(i int) core.ObjectKey {
	s := fmt.Sprintf("object-%d", i)
	return core.ObjectKey{Namespace: "bench", ObjectKey: s, RouteKey: s}
}

func stopManager(m provider.WorkerManagerI) { m.Stop(); m.WaitStop() }

// warm 创建 n 个对象并等它们全部完成 Init。
func warm(b *testing.B, m provider.WorkerManagerI, n int) []core.ObjectKey {
	b.Helper()
	keys := make([]core.ObjectKey, n)
	var wg sync.WaitGroup
	for i := range keys {
		keys[i] = benchKey(i)
		wg.Add(1)
		for m.Dispatch(keys[i], func(core.WrapObject, error) { wg.Done() }) != nil {
			runtime.Gosched()
		}
	}
	wg.Wait()
	return keys
}

func forEachImpl(b *testing.B, adjust func(*worker3.Config), fn func(b *testing.B, m provider.WorkerManagerI)) {
	for _, impl := range benchImpls {
		b.Run(impl.name, func(b *testing.B) {
			m := impl.new(adjust)
			defer stopManager(m)
			fn(b, m)
		})
	}
}

// 发一个、等结果：对象空闲时的唤醒开销。
func BenchmarkIdleWake(b *testing.B) {
	forEachImpl(b, nil, func(b *testing.B, m provider.WorkerManagerI) {
		key := warm(b, m, 1)[0]
		done := make(chan struct{}, 1)
		task := func(core.WrapObject, error) { done <- struct{}{} }
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if err := m.Dispatch(key, task); err != nil {
				b.Fatal(err)
			}
			<-done
		}
	})
}

// P 个调用方对同一个对象各自「投递并等回复」（RPC 的形态）。
func BenchmarkHotObjectClosedLoop(b *testing.B) {
	for _, p := range []int{1, 8, 64, 512} {
		b.Run(fmt.Sprintf("P=%d", p), func(b *testing.B) {
			forEachImpl(b, nil, func(b *testing.B, m provider.WorkerManagerI) {
				key := warm(b, m, 1)[0]
				var next atomic.Int64
				var wg sync.WaitGroup
				b.ReportAllocs()
				b.ResetTimer()
				for range p {
					wg.Go(func() {
						done := make(chan struct{}, 1)
						task := func(core.WrapObject, error) { done <- struct{}{} }
						for next.Add(1) <= int64(b.N) {
							for m.Dispatch(key, task) != nil {
								runtime.Gosched()
							}
							<-done
						}
					})
				}
				wg.Wait()
			})
		})
	}
}

// 队列被打满后紧密重试：每次 Dispatch 尝试（成功或 ErrObjectBusy）的开销。
func BenchmarkHotObjectOverload(b *testing.B) {
	for _, p := range []int{8, 64} {
		b.Run(fmt.Sprintf("P=%d", p), func(b *testing.B) {
			forEachImpl(b, nil, func(b *testing.B, m provider.WorkerManagerI) {
				key := warm(b, m, 1)[0]
				var next atomic.Int64
				var wg sync.WaitGroup
				task := func(core.WrapObject, error) {}
				b.ReportAllocs()
				b.ResetTimer()
				for range p {
					wg.Go(func() {
						for next.Add(1) <= int64(b.N) {
							_ = m.Dispatch(key, task)
						}
					})
				}
				wg.Wait()
			})
		})
	}
}

// 向 1 万个已存在的对象随机投递（不等结果）。
func BenchmarkManyObjectsDispatch(b *testing.B) {
	forEachImpl(b, nil, func(b *testing.B, m provider.WorkerManagerI) {
		keys := warm(b, m, 10000)
		task := func(core.WrapObject, error) {}
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			r := rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())) //nolint:gosec // 基准里挑对象用，不用于密码学。
			for pb.Next() {
				_ = m.Dispatch(keys[r.IntN(len(keys))], task)
			}
		})
	})
}

// 开启淘汰、失败表非空时，对已有对象的 Dispatch 不应比默认配置慢（只对 worker3 有意义）。
func BenchmarkDispatchWithEvictionAndFailures(b *testing.B) {
	configs := map[string]func(*worker3.Config){
		"default": nil,
		"eviction": func(c *worker3.Config) {
			c.EvictDuration, c.EvictMaxIdleTime = 10*time.Millisecond, time.Hour
		},
		"failures": func(c *worker3.Config) {
			c.InitBackoff = func(core.ObjectKey, int, error) time.Duration { return time.Hour }
		},
	}
	// "fail" 命名空间的对象 Init 失败，只有 failures 配置会投递它们。
	factory := core.ManagedObjectFactoryFunc(func(k core.ObjectKey) core.ManagedObjectI {
		if k.Namespace == "fail" {
			return &failingMO{benchMO{key: k}}
		}
		return benchFactory.NewManagedObject(k)
	})
	for _, name := range []string{"default", "eviction", "failures"} {
		b.Run(name, func(b *testing.B) {
			m := worker3.New(factory, func(c *worker3.Config) { c.StuckThreshold = 0 }, configs[name])
			defer stopManager(m)
			if name == "failures" {
				// 写入 1 万条失败记录。
				var wg sync.WaitGroup
				for i := range 10000 {
					wg.Add(1)
					k := core.ObjectKey{Namespace: "fail", ObjectKey: fmt.Sprint(i)}
					if err := m.Dispatch(k, func(core.WrapObject, error) { wg.Done() }); err != nil {
						wg.Done()
					}
				}
				wg.Wait()
			}
			key := warm(b, m, 1)[0]
			done := make(chan struct{}, 1)
			task := func(core.WrapObject, error) { done <- struct{}{} }
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if err := m.Dispatch(key, task); err != nil {
					b.Fatal(err)
				}
				<-done
			}
		})
	}
}

type failingMO struct{ benchMO }

func (*failingMO) Init() error { return context.DeadlineExceeded }

// 每个空闲对象常驻的堆与栈（字节 / 对象）。
func BenchmarkIdleObjectMemory(b *testing.B) {
	const n = 20000
	forEachImpl(b, nil, func(b *testing.B, m provider.WorkerManagerI) {
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		warm(b, m, n)
		runtime.GC()
		runtime.ReadMemStats(&after)
		b.ReportMetric(float64(after.HeapAlloc-before.HeapAlloc)/n, "heap-B/object")
		b.ReportMetric(float64(after.StackInuse-before.StackInuse)/n, "stack-B/object")
		b.ReportMetric(0, "ns/op")
	})
}

// 关闭 2 万个对象（Destroy 为空操作）的耗时。
func BenchmarkStop20k(b *testing.B) {
	const n = 20000
	for _, impl := range benchImpls {
		b.Run(impl.name, func(b *testing.B) {
			var total time.Duration
			for range b.N {
				m := impl.new(func(c *worker3.Config) { c.DestroyConcurrency = 64 })
				warm(b, m, n)
				start := time.Now()
				stopManager(m)
				total += time.Since(start)
			}
			b.ReportMetric(float64(total.Milliseconds())/float64(b.N), "ms/stop")
			b.ReportMetric(0, "ns/op")
		})
	}
}

// 一次迁移扫描（没有对象需要迁走）的耗时：dispatcher 事件循环被它同步阻塞的时间。
func BenchmarkMigrationScan(b *testing.B) {
	for _, n := range []int{10000, 100000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			forEachImpl(b, nil, func(b *testing.B, m provider.WorkerManagerI) {
				warm(b, m, n)
				mine := func(core.ObjectKey) bool { return true }
				b.ResetTimer()
				for range b.N {
					m.CheckAndKickObjects(mine)
				}
			})
		})
	}
}
