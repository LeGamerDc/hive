package benchmark

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/tests/testpb"
)

// BenchmarkTickSingleObject 测量单对象 Tick 开销
func BenchmarkTickSingleObject(b *testing.B) {
	env, err := NewBenchEnv(DefaultBenchConfig())
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	// Create a single object
	ctx := env.ContextWithObjectKey("tick-single")
	_, _ = env.Client().Echo(ctx, &testpb.EchoRequest{Message: "init"})

	wm := env.WorkerManager()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// Trigger tick on all shards (will tick the single object once per tick cycle)
		for shard := 0; shard < wm.Shards(); shard++ {
			wm.Tick(shard, int64(i))
		}
	}
}

// BenchmarkTickBatchObjects 测量批量对象 Tick 性能
func BenchmarkTickBatchObjects(b *testing.B) {
	objectCounts := []int{100, 500}

	for _, count := range objectCounts {
		b.Run(fmt.Sprintf("objects=%d", count), func(b *testing.B) {

			env, err := NewBenchEnv(DefaultBenchConfig())
			if err != nil {
				b.Fatalf("failed to create bench env: %v", err)
			}
			defer env.Close()

			// Create objects
			createObjectsConcurrently(env, count, 50)

			wm := env.WorkerManager()
			shards := wm.Shards()

			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				// One complete tick cycle
				for shard := range shards {
					wm.Tick(shard, int64(i))
				}
			}
		})
	}
}

// BenchmarkTickShardIteration 测量分片遍历性能
func BenchmarkTickShardIteration(b *testing.B) {
	env, err := NewBenchEnv(DefaultBenchConfig())
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	// Create objects distributed across shards
	objectCount := 100
	createObjectsConcurrently(env, objectCount, 50)

	wm := env.WorkerManager()
	shards := wm.Shards()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		count := 0
		for shard := range shards {
			wm.IterateShard(shard, func(_ core.ObjectKey, dispatch func(core.Task) error) bool {
				count++
				return false
			})
		}
	}
}

// BenchmarkTickShardDispatch 测量遍历时派发任务的性能
func BenchmarkTickShardDispatch(b *testing.B) {
	env, err := NewBenchEnv(DefaultBenchConfig())
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	// Create objects
	objectCount := 100
	createObjectsConcurrently(env, objectCount, 50)

	wm := env.WorkerManager()
	shards := wm.Shards()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var dispatched atomic.Int64
		var wg atomic.Int64

		// Count how many objects we expect to dispatch to
		wg.Store(int64(objectCount))

		for shard := range shards {
			wm.IterateShard(shard, func(_ core.ObjectKey, dispatch func(core.Task) error) bool {
				err := dispatch(func(obj core.WrapObject, err error) {
					dispatched.Add(1)
				})
				if err != nil {
					wg.Add(-1) // Don't wait for failed dispatches
				}
				return false
			})
		}

		// Wait for dispatches to complete (with timeout)
		deadline := time.Now().Add(time.Second)
		for dispatched.Load() < wg.Load() && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
	}
}

// BenchmarkTickWithStream 测量有 Stream 连接时的 Tick 性能
func BenchmarkTickWithStream(b *testing.B) {
	if testing.Short() {
		b.Skip("skipping stream benchmark in short mode")
	}

	config := StreamBenchConfig()
	env, err := NewBenchEnv(config)
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	// Create objects with stream connections
	objectCount := 100
	streams := make([]interface{ Close() error }, objectCount)
	for i := range objectCount {
		ctx := env.ContextWithObjectKey(fmt.Sprintf("tick-stream-%d", i))
		stream, err := env.StreamClient().Connect(ctx)
		if err != nil {
			b.Fatalf("connect failed: %v", err)
		}
		defer stream.Close()
		streams[i] = stream
	}

	wm := env.WorkerManager()
	shards := wm.Shards()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for shard := range shards {
			wm.Tick(shard, int64(i))
		}
	}
}

// BenchmarkTickLatencyPerObject 测量每对象平均 Tick 延迟
func BenchmarkTickLatencyPerObject(b *testing.B) {
	objectCounts := []int{100, 500}

	for _, count := range objectCounts {
		b.Run(fmt.Sprintf("objects=%d", count), func(b *testing.B) {
			env, err := NewBenchEnv(DefaultBenchConfig())
			if err != nil {
				b.Fatalf("failed to create bench env: %v", err)
			}
			defer env.Close()

			// Create objects
			createObjectsConcurrently(env, count, 50)

			wm := env.WorkerManager()
			shards := wm.Shards()

			b.ResetTimer()
			start := time.Now()
			for i := 0; i < b.N; i++ {
				for shard := range shards {
					wm.Tick(shard, int64(i))
				}
			}
			elapsed := time.Since(start)

			b.StopTimer()

			// Report per-object tick latency
			if b.N > 0 && count > 0 {
				totalTicks := int64(b.N) * int64(count)
				nsPerTick := elapsed.Nanoseconds() / totalTicks
				b.ReportMetric(float64(nsPerTick), "ns/tick")
			}
		})
	}
}

// BenchmarkTickRoundDistribution 测量 Tick 轮次分布性能
func BenchmarkTickRoundDistribution(b *testing.B) {
	env, err := NewBenchEnv(DefaultBenchConfig())
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	// Create objects
	objectCount := 500
	createObjectsConcurrently(env, objectCount, 50)

	wm := env.WorkerManager()
	shards := wm.Shards()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// Simulate multiple tick rounds
		for round := range int64(10) {
			for shard := range shards {
				wm.Tick(shard, round)
			}
		}
	}
}

// BenchmarkTickDuringRPC 测量 RPC 和 Tick 并发时的性能
func BenchmarkTickDuringRPC(b *testing.B) {
	env, err := NewBenchEnv(DefaultBenchConfig())
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	// Create objects
	objectCount := 100
	createObjectsConcurrently(env, objectCount, 50)

	wm := env.WorkerManager()
	shards := wm.Shards()

	// Start tick goroutine
	tickDone := make(chan struct{})
	tickCount := atomic.Int64{}
	go func() {
		for {
			select {
			case <-tickDone:
				return
			default:
				round := tickCount.Add(1)
				for shard := range shards {
					wm.Tick(shard, round)
				}
				time.Sleep(time.Millisecond)
			}
		}
	}()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ctx := env.ContextWithObjectKey(fmt.Sprintf("bench-obj-%d", i%objectCount))
		_, _ = env.Client().Echo(ctx, &testpb.EchoRequest{Message: "tick-rpc"})
	}
	b.StopTimer()

	close(tickDone)
}

// BenchmarkTickOverhead 测量 Tick 调度本身的开销（不包括业务逻辑）
func BenchmarkTickOverhead(b *testing.B) {
	env, err := NewBenchEnv(DefaultBenchConfig())
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	wm := env.WorkerManager()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// Tick empty shard
		wm.Tick(0, int64(i))
	}
}

// BenchmarkTickHighFrequency 测量高频 Tick 性能
func BenchmarkTickHighFrequency(b *testing.B) {
	env, err := NewBenchEnv(DefaultBenchConfig())
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	// Create objects
	objectCount := 100
	createObjectsConcurrently(env, objectCount, 50)

	wm := env.WorkerManager()
	shards := wm.Shards()

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		round := int64(0)
		for pb.Next() {
			for shard := range shards {
				wm.Tick(shard, round)
			}
			round++
		}
	})
}

// BenchmarkTickVsDispatch 对比 Tick 和 Dispatch 开销
func BenchmarkTickVsDispatch(b *testing.B) {
	env, err := NewBenchEnv(DefaultBenchConfig())
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	// Create single object for comparison
	key := core.ObjectKey{
		Namespace: env.Namespace(),
		RouteKey:  "tick-vs-dispatch",
		ObjectKey: "tick-vs-dispatch",
	}

	done := make(chan struct{})
	_ = env.Dispatcher().Dispatch(key, func(obj core.WrapObject, err error) {
		close(done)
	})
	<-done

	wm := env.WorkerManager()

	b.Run("Tick", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			for shard := 0; shard < wm.Shards(); shard++ {
				wm.Tick(shard, int64(i))
			}
		}
	})

	b.Run("Dispatch", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			done := make(chan struct{})
			_ = env.Dispatcher().Dispatch(key, func(obj core.WrapObject, err error) {
				close(done)
			})
			<-done
		}
	})
}
