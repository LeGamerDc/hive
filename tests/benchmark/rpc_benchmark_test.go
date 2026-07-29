package benchmark

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	sctx "github.com/legamerdc/hive/context"
	"github.com/legamerdc/hive/tests/testpb"
)

// BenchmarkRPCEmptyPayload 测量空载 RPC 请求延迟
func BenchmarkRPCEmptyPayload(b *testing.B) {
	env, err := NewBenchEnv(DefaultBenchConfig())
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	ctx := env.ContextWithObjectKey("empty-payload-obj")

	// 预热
	for range 10 {
		_, _ = env.Client().Echo(ctx, &testpb.EchoRequest{Message: ""})
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: ""})
		if err != nil {
			b.Fatalf("RPC failed: %v", err)
		}
	}
}

// BenchmarkRPCSameObject 测量同一对象的稳态 RPC 延迟
func BenchmarkRPCSameObject(b *testing.B) {
	env, err := NewBenchEnv(DefaultBenchConfig())
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	ctx := env.ContextWithObjectKey("same-obj")

	// 预热，确保对象已创建
	for range 20 {
		_, _ = env.Client().Echo(ctx, &testpb.EchoRequest{Message: "warmup"})
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: "test"})
		if err != nil {
			b.Fatalf("RPC failed: %v", err)
		}
	}
}

// BenchmarkRPCDifferentObjects 测量访问不同对象的 RPC 延迟
func BenchmarkRPCDifferentObjects(b *testing.B) {
	env, err := NewBenchEnv(DefaultBenchConfig())
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	// 预创建对象
	objectCount := 100
	createObjectsConcurrently(env, objectCount, 10)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ctx := env.ContextWithObjectKey(fmt.Sprintf("bench-obj-%d", i%objectCount))
		_, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: "test"})
		if err != nil {
			b.Fatalf("RPC failed: %v", err)
		}
	}
}

// BenchmarkRPCWithPayload 测量不同 payload 大小的 RPC 延迟
func BenchmarkRPCWithPayload(b *testing.B) {
	payloadSizes := []int{64, 1024}

	for _, size := range payloadSizes {
		b.Run(fmt.Sprintf("size=%d", size), func(b *testing.B) {
			env, err := NewBenchEnv(DefaultBenchConfig())
			if err != nil {
				b.Fatalf("failed to create bench env: %v", err)
			}
			defer env.Close()

			ctx := env.ContextWithObjectKey(fmt.Sprintf("payload-%d-obj", size))
			payload := string(make([]byte, size))

			// 预热
			for range 10 {
				_, _ = env.Client().Echo(ctx, &testpb.EchoRequest{Message: payload})
			}

			b.ResetTimer()
			b.SetBytes(int64(size))
			for i := 0; i < b.N; i++ {
				_, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: payload})
				if err != nil {
					b.Fatalf("RPC failed: %v", err)
				}
			}
		})
	}
}

// BenchmarkRPCParallel 测量并行 RPC 性能
func BenchmarkRPCParallel(b *testing.B) {
	env, err := NewBenchEnv(DefaultBenchConfig())
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	// 预创建对象
	objectCount := 100
	createObjectsConcurrently(env, objectCount, 10)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			ctx := env.ContextWithObjectKey(fmt.Sprintf("bench-obj-%d", i%objectCount))
			_, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: "parallel"})
			if err != nil {
				b.Errorf("RPC failed: %v", err)
				return
			}
			i++
		}
	})
}

// BenchmarkRPCConcurrencySingleObject 测量单对象并发 RPC 性能
func BenchmarkRPCConcurrencySingleObject(b *testing.B) {
	env, err := NewBenchEnv(DefaultBenchConfig())
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	ctx := env.ContextWithObjectKey("single-concurrent-obj")

	// 预热
	for range 20 {
		_, _ = env.Client().Echo(ctx, &testpb.EchoRequest{Message: "warmup"})
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: "concurrent"})
			if err != nil {
				b.Errorf("RPC failed: %v", err)
				return
			}
		}
	})
}

// TestRPCFirstRequest 测量首次请求（包含对象创建）的开销
// 这个测试每次需要重建环境，不适合作为 Benchmark，改用 Test 前缀
func TestRPCFirstRequest(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping first request test in short mode")
	}

	// 运行多次取平均值
	iterations := 5
	var totalDuration time.Duration

	for i := range iterations {
		env, err := NewBenchEnv(DefaultBenchConfig())
		if err != nil {
			t.Fatalf("failed to create bench env: %v", err)
		}

		start := time.Now()
		ctx := env.ContextWithObjectKey(fmt.Sprintf("first-req-%d", i))
		_, err = env.Client().Echo(ctx, &testpb.EchoRequest{Message: "first"})
		elapsed := time.Since(start)

		env.Close()

		if err != nil {
			t.Fatalf("RPC failed: %v", err)
		}

		totalDuration += elapsed
	}

	avgDuration := totalDuration / time.Duration(iterations)
	t.Logf("First request average latency: %v (over %d iterations)", avgDuration, iterations)
}

// BenchmarkRPCBatchRequests 测量批量请求性能
func BenchmarkRPCBatchRequests(b *testing.B) {
	batchSizes := []int{10, 50}

	for _, batchSize := range batchSizes {
		b.Run(fmt.Sprintf("batch=%d", batchSize), func(b *testing.B) {
			env, err := NewBenchEnv(DefaultBenchConfig())
			if err != nil {
				b.Fatalf("failed to create bench env: %v", err)
			}
			defer env.Close()

			// 预创建对象
			createObjectsConcurrently(env, batchSize, 10)

			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var wg sync.WaitGroup
				wg.Add(batchSize)
				for j := range batchSize {
					go func(idx int) {
						defer wg.Done()
						ctx := env.ContextWithObjectKey(fmt.Sprintf("bench-obj-%d", idx))
						_, _ = env.Client().Echo(ctx, &testpb.EchoRequest{Message: "batch"})
					}(j)
				}
				wg.Wait()
			}
		})
	}
}

// BenchmarkRPCWithTimeout 测量带超时的 RPC
func BenchmarkRPCWithTimeout(b *testing.B) {
	env, err := NewBenchEnv(DefaultBenchConfig())
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	baseCtx := env.ContextWithObjectKey("timeout-obj")

	// 预热
	for range 10 {
		ctx, cancel := context.WithTimeout(baseCtx, time.Second)
		_, _ = env.Client().Echo(ctx, &testpb.EchoRequest{Message: "warmup"})
		cancel()
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ctx, cancel := context.WithTimeout(baseCtx, time.Second)
		_, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: "timeout"})
		cancel()
		if err != nil {
			b.Fatalf("RPC failed: %v", err)
		}
	}
}

// BenchmarkRPCIncrCounter 测量带状态修改的 RPC
func BenchmarkRPCIncrCounter(b *testing.B) {
	env, err := NewBenchEnv(DefaultBenchConfig())
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	ctx := env.ContextWithObjectKey("incr-counter-obj")

	// 预热
	for range 10 {
		_, _ = env.Client().IncrCounter(ctx, &testpb.IncrCounterRequest{Delta: 1})
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := env.Client().IncrCounter(ctx, &testpb.IncrCounterRequest{Delta: 1})
		if err != nil {
			b.Fatalf("RPC failed: %v", err)
		}
	}
}

// BenchmarkRPCContextCreation 测量 context 创建开销
func BenchmarkRPCContextCreation(b *testing.B) {
	ctx := context.Background()
	ns := "test-ns"

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = sctx.WithNsAndObjectKey(ctx, ns, fmt.Sprintf("obj-%d", i%100))
	}
}
