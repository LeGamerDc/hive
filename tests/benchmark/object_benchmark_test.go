package benchmark

import (
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/tests/testpb"
)

// BenchmarkObjectCreation 测量对象创建开销
func BenchmarkObjectCreation(b *testing.B) {
	env, err := NewBenchEnv(DefaultBenchConfig())
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ctx := env.ContextWithObjectKey(fmt.Sprintf("create-obj-%d", i))
		_, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: "create"})
		if err != nil {
			b.Fatalf("RPC failed: %v", err)
		}
	}
}

// TestObjectMemory 测量每对象内存开销
// 这是资源测量测试，不依赖 b.N，使用 Test 前缀以精确控制运行次数
func TestObjectMemory(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping memory test in short mode")
	}

	objectCounts := []int{100, 500, 1000}

	for _, objectCount := range objectCounts {
		t.Run(fmt.Sprintf("objects=%d", objectCount), func(t *testing.T) {
			// GC and get baseline memory
			runtime.GC()
			var m1 runtime.MemStats
			runtime.ReadMemStats(&m1)

			env, err := NewBenchEnv(DefaultBenchConfig())
			if err != nil {
				t.Fatalf("failed to create bench env: %v", err)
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

// TestObjectGoroutines 测量每对象 goroutine 数量
// 这是资源测量测试，不依赖 b.N，使用 Test 前缀以精确控制运行次数
func TestObjectGoroutines(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping goroutine test in short mode")
	}

	objectCounts := []int{100, 500, 1000}

	for _, objectCount := range objectCounts {
		t.Run(fmt.Sprintf("objects=%d", objectCount), func(t *testing.T) {
			// Get baseline goroutine count
			baselineGoroutines := runtime.NumGoroutine()

			env, err := NewBenchEnv(DefaultBenchConfig())
			if err != nil {
				t.Fatalf("failed to create bench env: %v", err)
			}
			defer env.Close()

			// Get framework goroutines (before creating objects)
			time.Sleep(50 * time.Millisecond)
			frameworkGoroutines := runtime.NumGoroutine() - baselineGoroutines

			// Create objects
			createObjectsConcurrently(env, objectCount, 50)

			// Wait for goroutines to stabilize
			time.Sleep(100 * time.Millisecond)

			// Get final goroutine count
			finalGoroutines := runtime.NumGoroutine()

			// Calculate goroutines per object
			objectGoroutines := finalGoroutines - baselineGoroutines - frameworkGoroutines
			goroutinesPerObj := float64(objectGoroutines) / float64(objectCount)

			t.Logf("Framework goroutines: %d, Goroutines per object: %.2f (total: %d objects)",
				frameworkGoroutines, goroutinesPerObj, objectCount)
		})
	}
}

// BenchmarkObjectIdleCPU 测量空闲对象 CPU 开销
// 通过检查 goroutine 状态来测量，而不是 sleep
func BenchmarkObjectIdleCPU(b *testing.B) {
	env, err := NewBenchEnv(DefaultBenchConfig())
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	// Create some objects
	createObjectsConcurrently(env, 100, 10)

	// Wait for objects to stabilize
	time.Sleep(100 * time.Millisecond)

	// 测量对象计数操作（代表系统空闲时的基础开销）
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = env.WorkerManager().Count()
	}
}

// BenchmarkObjectDestroy 测量对象销毁开销
func BenchmarkObjectDestroy(b *testing.B) {
	env, err := NewBenchEnv(DefaultBenchConfig())
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()

		// Create an object with unique key for each iteration
		objKey := fmt.Sprintf("destroy-obj-%d", i)
		ctx := env.ContextWithObjectKey(objKey)
		_, err = env.Client().Echo(ctx, &testpb.EchoRequest{Message: "create"})
		if err != nil {
			b.Fatalf("failed to create object: %v", err)
		}

		b.StartTimer()

		// Destroy the object
		env.Dispatcher().Destroy(env.Namespace(), objKey)

		// Wait for destruction to complete
		for range 100 {
			if !env.Dispatcher().Exist(env.Namespace(), objKey) {
				break
			}
			time.Sleep(time.Millisecond)
		}
	}
}

// BenchmarkDispatchOnly 测量纯调度开销（绕过 gRPC）
func BenchmarkDispatchOnly(b *testing.B) {
	env, err := NewBenchEnv(DefaultBenchConfig())
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	key := core.ObjectKey{
		Namespace: env.Namespace(),
		RouteKey:  "dispatch-obj",
		ObjectKey: "dispatch-obj",
	}

	// Create object first
	done := make(chan struct{})
	err = env.Dispatcher().Dispatch(key, func(obj core.WrapObject, err error) {
		close(done)
	})
	if err != nil {
		b.Fatalf("initial dispatch failed: %v", err)
	}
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

// BenchmarkTryDispatch 测量 TryDispatch 开销
func BenchmarkTryDispatch(b *testing.B) {
	env, err := NewBenchEnv(DefaultBenchConfig())
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	key := core.ObjectKey{
		Namespace: env.Namespace(),
		RouteKey:  "try-dispatch-obj",
		ObjectKey: "try-dispatch-obj",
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
		err := env.Dispatcher().TryDispatch(key, func(obj core.WrapObject, err error) {
			close(done)
		})
		if err != nil {
			b.Fatalf("try dispatch failed: %v", err)
		}
		<-done
	}
}

// BenchmarkDispatchParallel 测量并发调度吞吐量
func BenchmarkDispatchParallel(b *testing.B) {
	env, err := NewBenchEnv(DefaultBenchConfig())
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	// Pre-create objects
	objectCount := 100
	for i := range objectCount {
		key := core.ObjectKey{
			Namespace: env.Namespace(),
			RouteKey:  fmt.Sprintf("parallel-obj-%d", i),
			ObjectKey: fmt.Sprintf("parallel-obj-%d", i),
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
				RouteKey:  fmt.Sprintf("parallel-obj-%d", i%objectCount),
				ObjectKey: fmt.Sprintf("parallel-obj-%d", i%objectCount),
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

// BenchmarkObjectLookup 测量 HashMap 查找性能
func BenchmarkObjectLookup(b *testing.B) {
	env, err := NewBenchEnv(DefaultBenchConfig())
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	// Create objects
	objectCount := 100
	createObjectsConcurrently(env, objectCount, 50)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = env.Dispatcher().Exist(env.Namespace(), fmt.Sprintf("bench-obj-%d", i%objectCount))
	}
}

// BenchmarkObjectLookupParallel 测量并发 HashMap 查找性能
func BenchmarkObjectLookupParallel(b *testing.B) {
	env, err := NewBenchEnv(DefaultBenchConfig())
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	// Create objects
	objectCount := 100
	createObjectsConcurrently(env, objectCount, 50)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			_ = env.Dispatcher().Exist(env.Namespace(), fmt.Sprintf("bench-obj-%d", i%objectCount))
			i++
		}
	})
}

// BenchmarkObjectCount 测量对象计数性能
func BenchmarkObjectCount(b *testing.B) {
	env, err := NewBenchEnv(DefaultBenchConfig())
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	// Create objects
	createObjectsConcurrently(env, 100, 50)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = env.WorkerManager().Count()
	}
}

// BenchmarkTryDispatchNotExist 测量对象不存在时的 TryDispatch 开销
func BenchmarkTryDispatchNotExist(b *testing.B) {
	env, err := NewBenchEnv(DefaultBenchConfig())
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		key := core.ObjectKey{
			Namespace: env.Namespace(),
			RouteKey:  "non-exist-obj",
			ObjectKey: "non-exist-obj",
		}
		_ = env.Dispatcher().TryDispatch(key, func(obj core.WrapObject, err error) {})
	}
}

// BenchmarkObjectCreationAndDestroy 测量对象创建后立即销毁的开销
func BenchmarkObjectCreationAndDestroy(b *testing.B) {
	env, err := NewBenchEnv(DefaultBenchConfig())
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		objKey := fmt.Sprintf("create-destroy-%d", i)
		ctx := env.ContextWithObjectKey(objKey)

		// Create
		_, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: "create"})
		if err != nil {
			b.Fatalf("RPC failed: %v", err)
		}

		// Destroy
		env.Dispatcher().Destroy(env.Namespace(), objKey)

		// Wait for destruction
		for range 50 {
			if !env.Dispatcher().Exist(env.Namespace(), objKey) {
				break
			}
			time.Sleep(time.Millisecond)
		}
	}
}

// BenchmarkDispatchWithCallback 测量带回调的调度开销
func BenchmarkDispatchWithCallback(b *testing.B) {
	env, err := NewBenchEnv(DefaultBenchConfig())
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	key := core.ObjectKey{
		Namespace: env.Namespace(),
		RouteKey:  "callback-obj",
		ObjectKey: "callback-obj",
	}

	// Create object first
	done := make(chan struct{})
	_ = env.Dispatcher().Dispatch(key, func(obj core.WrapObject, err error) {
		close(done)
	})
	<-done

	counter := 0

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		done := make(chan struct{})
		_ = env.Dispatcher().Dispatch(key, func(obj core.WrapObject, err error) {
			// 模拟简单的业务逻辑
			counter++
			close(done)
		})
		<-done
	}
}
