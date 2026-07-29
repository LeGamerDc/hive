package benchmark

import (
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/tests/testpb"
)

// BenchmarkStatefulRPCSameObject 测量 Stateful 模式同一对象的稳态 RPC
func BenchmarkStatefulRPCSameObject(b *testing.B) {
	if testing.Short() {
		b.Skip("skipping stateful benchmark in short mode")
	}

	config := StatefulBenchConfig()
	// 使用 mock lock 避免 Redis 连接问题
	config.AcquireDelay = 0
	config.ReleaseDelay = 0
	config.RefreshDelay = 0

	env, err := NewBenchEnv(config)
	if err != nil {
		b.Skipf("failed to create bench env: %v", err)
	}
	defer env.Close()

	ctx := env.ContextWithObjectKey("stateful-same-obj")

	// 预热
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

// BenchmarkStatefulRPCDifferentObjects 测量 Stateful 模式多对象 RPC
func BenchmarkStatefulRPCDifferentObjects(b *testing.B) {
	if testing.Short() {
		b.Skip("skipping stateful benchmark in short mode")
	}

	config := StatefulBenchConfig()
	config.AcquireDelay = 0
	config.ReleaseDelay = 0
	config.RefreshDelay = 0

	env, err := NewBenchEnv(config)
	if err != nil {
		b.Skipf("failed to create bench env: %v", err)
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

// BenchmarkStatefulRPCParallel 测量 Stateful 模式并行 RPC
func BenchmarkStatefulRPCParallel(b *testing.B) {
	if testing.Short() {
		b.Skip("skipping stateful benchmark in short mode")
	}

	config := StatefulBenchConfig()
	config.AcquireDelay = 0
	config.ReleaseDelay = 0
	config.RefreshDelay = 0

	env, err := NewBenchEnv(config)
	if err != nil {
		b.Skipf("failed to create bench env: %v", err)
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

// BenchmarkStatefulObjectCreation 测量 Stateful 模式对象创建
func BenchmarkStatefulObjectCreation(b *testing.B) {
	if testing.Short() {
		b.Skip("skipping stateful benchmark in short mode")
	}

	config := StatefulBenchConfig()
	config.AcquireDelay = 0
	config.ReleaseDelay = 0
	config.RefreshDelay = 0

	env, err := NewBenchEnv(config)
	if err != nil {
		b.Skipf("failed to create bench env: %v", err)
	}
	defer env.Close()

	env.ResetLockStats()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ctx := env.ContextWithObjectKey(fmt.Sprintf("stateful-create-%d", i))
		_, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: "create"})
		if err != nil {
			b.Fatalf("RPC failed: %v", err)
		}
	}
	b.StopTimer()

	// 报告锁操作次数
	acquire, _, _ := env.LockStats()
	if b.N > 0 {
		b.ReportMetric(float64(acquire)/float64(b.N), "lock_acquires/op")
	}
}

// TestStatefulObjectMemory 测量 Stateful 模式每对象内存
// 这是资源测量测试，不依赖 b.N，使用 Test 前缀以精确控制运行次数
func TestStatefulObjectMemory(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping memory test in short mode")
	}

	objectCounts := []int{100, 500, 1000}

	for _, objectCount := range objectCounts {
		t.Run(fmt.Sprintf("objects=%d", objectCount), func(t *testing.T) {
			config := StatefulBenchConfig()
			config.AcquireDelay = 0
			config.ReleaseDelay = 0
			config.RefreshDelay = 0

			// GC and get baseline memory
			runtime.GC()
			var m1 runtime.MemStats
			runtime.ReadMemStats(&m1)

			env, err := NewBenchEnv(config)
			if err != nil {
				t.Skipf("failed to create bench env: %v", err)
			}
			defer env.Close()

			// Create objects
			createObjectsConcurrently(env, objectCount, 50)

			// GC and get final memory
			runtime.GC()
			var m2 runtime.MemStats
			runtime.ReadMemStats(&m2)

			// Report memory per object
			memPerObj := float64(m2.Alloc-m1.Alloc) / float64(objectCount)
			t.Logf("Memory per object: %.2f bytes (total: %d objects)", memPerObj, objectCount)
		})
	}
}

// TestStatefulObjectGoroutines 测量 Stateful 模式每对象 goroutine 数
// 这是资源测量测试，不依赖 b.N，使用 Test 前缀以精确控制运行次数
func TestStatefulObjectGoroutines(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping goroutine test in short mode")
	}

	objectCounts := []int{100, 500, 1000}

	for _, objectCount := range objectCounts {
		t.Run(fmt.Sprintf("objects=%d", objectCount), func(t *testing.T) {
			config := StatefulBenchConfig()
			config.AcquireDelay = 0
			config.ReleaseDelay = 0
			config.RefreshDelay = 0

			// Get baseline goroutine count
			baselineGoroutines := runtime.NumGoroutine()

			env, err := NewBenchEnv(config)
			if err != nil {
				t.Skipf("failed to create bench env: %v", err)
			}
			defer env.Close()

			// Get framework goroutines
			time.Sleep(50 * time.Millisecond)
			frameworkGoroutines := runtime.NumGoroutine() - baselineGoroutines

			// Create objects
			createObjectsConcurrently(env, objectCount, 50)

			// Wait for goroutines to stabilize
			time.Sleep(100 * time.Millisecond)

			finalGoroutines := runtime.NumGoroutine()

			objectGoroutines := finalGoroutines - baselineGoroutines - frameworkGoroutines
			goroutinesPerObj := float64(objectGoroutines) / float64(objectCount)

			t.Logf("Framework goroutines: %d, Goroutines per object: %.2f (total: %d objects)",
				frameworkGoroutines, goroutinesPerObj, objectCount)
		})
	}
}

// BenchmarkStatefulDispatchOnly 测量 Stateful 模式纯调度开销
func BenchmarkStatefulDispatchOnly(b *testing.B) {
	if testing.Short() {
		b.Skip("skipping stateful benchmark in short mode")
	}

	config := StatefulBenchConfig()
	config.AcquireDelay = 0
	config.ReleaseDelay = 0
	config.RefreshDelay = 0

	env, err := NewBenchEnv(config)
	if err != nil {
		b.Skipf("failed to create bench env: %v", err)
	}
	defer env.Close()

	key := core.ObjectKey{
		Namespace: env.Namespace(),
		RouteKey:  "stateful-dispatch-obj",
		ObjectKey: "stateful-dispatch-obj",
	}

	// Create object first
	done := make(chan struct{})
	_ = env.Dispatcher().Dispatch(key, func(obj core.WrapObject, err error) {
		close(done)
	})
	<-done

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		done := make(chan struct{})
		err := env.Dispatcher().Dispatch(key, func(obj core.WrapObject, err error) {
			close(done)
		})
		if err != nil {
			b.Fatalf("dispatch failed: %v", err)
		}
		<-done
	}
}

// BenchmarkStatefulDispatchParallel 测量 Stateful 模式并发调度
func BenchmarkStatefulDispatchParallel(b *testing.B) {
	if testing.Short() {
		b.Skip("skipping stateful benchmark in short mode")
	}

	config := StatefulBenchConfig()
	config.AcquireDelay = 0
	config.ReleaseDelay = 0
	config.RefreshDelay = 0

	env, err := NewBenchEnv(config)
	if err != nil {
		b.Skipf("failed to create bench env: %v", err)
	}
	defer env.Close()

	// Pre-create objects
	objectCount := 100
	for i := range objectCount {
		key := core.ObjectKey{
			Namespace: env.Namespace(),
			RouteKey:  fmt.Sprintf("stateful-parallel-%d", i),
			ObjectKey: fmt.Sprintf("stateful-parallel-%d", i),
		}
		done := make(chan struct{})
		_ = env.Dispatcher().Dispatch(key, func(obj core.WrapObject, err error) {
			close(done)
		})
		<-done
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			key := core.ObjectKey{
				Namespace: env.Namespace(),
				RouteKey:  fmt.Sprintf("stateful-parallel-%d", i%objectCount),
				ObjectKey: fmt.Sprintf("stateful-parallel-%d", i%objectCount),
			}
			done := make(chan struct{})
			_ = env.Dispatcher().Dispatch(key, func(obj core.WrapObject, err error) {
				close(done)
			})
			<-done
			i++
		}
	})
}

// BenchmarkStatefulVsStatelessRPC 对比 Stateful 和 Stateless RPC
func BenchmarkStatefulVsStatelessRPC(b *testing.B) {
	if testing.Short() {
		b.Skip("skipping stateful benchmark in short mode")
	}

	b.Run("Stateless", func(b *testing.B) {
		env, err := NewBenchEnv(DefaultBenchConfig())
		if err != nil {
			b.Fatalf("failed to create bench env: %v", err)
		}
		defer env.Close()

		ctx := env.ContextWithObjectKey("vs-stateless-obj")
		// 预热
		for range 20 {
			_, _ = env.Client().Echo(ctx, &testpb.EchoRequest{Message: "warmup"})
		}

		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, _ = env.Client().Echo(ctx, &testpb.EchoRequest{Message: "test"})
		}
	})

	b.Run("Stateful", func(b *testing.B) {
		config := StatefulBenchConfig()
		config.AcquireDelay = 0
		config.ReleaseDelay = 0
		config.RefreshDelay = 0

		env, err := NewBenchEnv(config)
		if err != nil {
			b.Skipf("failed to create bench env: %v", err)
		}
		defer env.Close()

		ctx := env.ContextWithObjectKey("vs-stateful-obj")
		// 预热
		for range 20 {
			_, _ = env.Client().Echo(ctx, &testpb.EchoRequest{Message: "warmup"})
		}

		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, _ = env.Client().Echo(ctx, &testpb.EchoRequest{Message: "test"})
		}
	})
}

// BenchmarkStatefulVsStatelessObjectCreation 对比对象创建
func BenchmarkStatefulVsStatelessObjectCreation(b *testing.B) {
	if testing.Short() {
		b.Skip("skipping stateful benchmark in short mode")
	}

	b.Run("Stateless", func(b *testing.B) {
		env, err := NewBenchEnv(DefaultBenchConfig())
		if err != nil {
			b.Fatalf("failed to create bench env: %v", err)
		}
		defer env.Close()

		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			ctx := env.ContextWithObjectKey(fmt.Sprintf("vs-stateless-create-%d", i))
			_, _ = env.Client().Echo(ctx, &testpb.EchoRequest{Message: "create"})
		}
	})

	b.Run("Stateful", func(b *testing.B) {
		config := StatefulBenchConfig()
		config.AcquireDelay = 0
		config.ReleaseDelay = 0
		config.RefreshDelay = 0

		env, err := NewBenchEnv(config)
		if err != nil {
			b.Skipf("failed to create bench env: %v", err)
		}
		defer env.Close()

		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			ctx := env.ContextWithObjectKey(fmt.Sprintf("vs-stateful-create-%d", i))
			_, _ = env.Client().Echo(ctx, &testpb.EchoRequest{Message: "create"})
		}
	})
}

// BenchmarkStatefulVsStatelessDispatch 对比调度
func BenchmarkStatefulVsStatelessDispatch(b *testing.B) {
	if testing.Short() {
		b.Skip("skipping stateful benchmark in short mode")
	}

	b.Run("Stateless", func(b *testing.B) {
		env, err := NewBenchEnv(DefaultBenchConfig())
		if err != nil {
			b.Fatalf("failed to create bench env: %v", err)
		}
		defer env.Close()

		key := core.ObjectKey{
			Namespace: env.Namespace(),
			RouteKey:  "vs-stateless-dispatch",
			ObjectKey: "vs-stateless-dispatch",
		}

		done := make(chan struct{})
		_ = env.Dispatcher().Dispatch(key, func(obj core.WrapObject, err error) {
			close(done)
		})
		<-done

		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			done := make(chan struct{})
			_ = env.Dispatcher().Dispatch(key, func(obj core.WrapObject, err error) {
				close(done)
			})
			<-done
		}
	})

	b.Run("Stateful", func(b *testing.B) {
		config := StatefulBenchConfig()
		config.AcquireDelay = 0
		config.ReleaseDelay = 0
		config.RefreshDelay = 0

		env, err := NewBenchEnv(config)
		if err != nil {
			b.Skipf("failed to create bench env: %v", err)
		}
		defer env.Close()

		key := core.ObjectKey{
			Namespace: env.Namespace(),
			RouteKey:  "vs-stateful-dispatch",
			ObjectKey: "vs-stateful-dispatch",
		}

		done := make(chan struct{})
		_ = env.Dispatcher().Dispatch(key, func(obj core.WrapObject, err error) {
			close(done)
		})
		<-done

		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			done := make(chan struct{})
			_ = env.Dispatcher().Dispatch(key, func(obj core.WrapObject, err error) {
				close(done)
			})
			<-done
		}
	})
}

// BenchmarkLockLatencyImpact 测量锁延迟对对象创建的影响
func BenchmarkLockLatencyImpact(b *testing.B) {
	if testing.Short() {
		b.Skip("skipping stateful benchmark in short mode")
	}

	delays := []time.Duration{
		0,
		1 * time.Millisecond,
	}

	for _, delay := range delays {
		b.Run(fmt.Sprintf("delay=%v", delay), func(b *testing.B) {
			config := StatefulBenchConfigWithLockDelay(delay)
			env, err := NewBenchEnv(config)
			if err != nil {
				b.Skipf("failed to create bench env: %v", err)
			}
			defer env.Close()

			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				ctx := env.ContextWithObjectKey(fmt.Sprintf("lock-delay-create-%d", i))
				_, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: "create"})
				if err != nil {
					b.Fatalf("RPC failed: %v", err)
				}
			}
		})
	}
}

// BenchmarkLockLatencyImpactSteadyState 测量锁延迟对稳态 RPC 的影响
func BenchmarkLockLatencyImpactSteadyState(b *testing.B) {
	if testing.Short() {
		b.Skip("skipping stateful benchmark in short mode")
	}

	delays := []time.Duration{
		0,
		1 * time.Millisecond,
		10 * time.Millisecond,
	}

	for _, delay := range delays {
		b.Run(fmt.Sprintf("delay=%v", delay), func(b *testing.B) {
			config := StatefulBenchConfigWithLockDelay(delay)
			env, err := NewBenchEnv(config)
			if err != nil {
				b.Skipf("failed to create bench env: %v", err)
			}
			defer env.Close()

			ctx := env.ContextWithObjectKey("lock-delay-steady-obj")
			// 预热并创建对象
			for range 20 {
				_, _ = env.Client().Echo(ctx, &testpb.EchoRequest{Message: "warmup"})
			}

			env.ResetLockStats()

			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: "test"})
				if err != nil {
					b.Fatalf("RPC failed: %v", err)
				}
			}
			b.StopTimer()

			// 报告每次请求的锁操作次数
			acquire, release, refresh := env.LockStats()
			totalLockOps := acquire + release + refresh
			if b.N > 0 {
				b.ReportMetric(float64(totalLockOps)/float64(b.N), "lock_ops/req")
			}
		})
	}
}
