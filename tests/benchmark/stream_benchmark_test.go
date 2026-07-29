package benchmark

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	sctx "github.com/legamerdc/hive/context"
	"github.com/legamerdc/hive/tests/testpb"
)

// BenchmarkStreamConnect 测量 Stream 连接建立开销
func BenchmarkStreamConnect(b *testing.B) {
	if testing.Short() {
		b.Skip("skipping stream benchmark in short mode")
	}

	b.Run("new_object", func(b *testing.B) {
		config := StreamBenchConfig()
		env, err := NewBenchEnv(config)
		if err != nil {
			b.Fatalf("failed to create bench env: %v", err)
		}
		defer env.Close()

		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			ctx := env.ContextWithObjectKey(fmt.Sprintf("stream-connect-new-%d", i))
			stream, err := env.StreamClient().Connect(ctx)
			if err != nil {
				b.Fatalf("connect failed: %v", err)
			}
			_ = stream.Close()
		}
	})

	b.Run("existing_object", func(b *testing.B) {
		config := StreamBenchConfig()
		env, err := NewBenchEnv(config)
		if err != nil {
			b.Fatalf("failed to create bench env: %v", err)
		}
		defer env.Close()

		// 预创建对象
		ctx := env.ContextWithObjectKey("stream-connect-existing")
		_, _ = env.Client().Echo(ctx, &testpb.EchoRequest{Message: "init"})

		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			stream, err := env.StreamClient().Connect(ctx)
			if err != nil {
				b.Fatalf("connect failed: %v", err)
			}
			_ = stream.Close()
		}
	})
}

// BenchmarkStreamSend 测量消息发送延迟
func BenchmarkStreamSend(b *testing.B) {
	if testing.Short() {
		b.Skip("skipping stream benchmark in short mode")
	}

	payloadSizes := []int{0, 1024}

	for _, size := range payloadSizes {
		b.Run(fmt.Sprintf("size=%d", size), func(b *testing.B) {
			config := StreamBenchConfig()
			env, err := NewBenchEnv(config)
			if err != nil {
				b.Fatalf("failed to create bench env: %v", err)
			}
			defer env.Close()

			ctx := env.ContextWithObjectKey(fmt.Sprintf("stream-send-%d", size))
			stream, err := env.StreamClient().Connect(ctx)
			if err != nil {
				b.Fatalf("connect failed: %v", err)
			}
			defer stream.Close()

			payload := make([]byte, size)

			// 预热
			for range 10 {
				_ = stream.Send(ctx, StreamAPIEcho, payload)
			}

			b.ResetTimer()
			b.SetBytes(int64(size))
			for i := 0; i < b.N; i++ {
				err := stream.Send(ctx, StreamAPIEcho, payload)
				if err != nil {
					b.Fatalf("send failed: %v", err)
				}
			}
		})
	}
}

// BenchmarkStreamRecv 测量消息接收延迟
func BenchmarkStreamRecv(b *testing.B) {
	if testing.Short() {
		b.Skip("skipping stream benchmark in short mode")
	}

	config := StreamBenchConfig()
	env, err := NewBenchEnv(config)
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	ctx := env.ContextWithObjectKey("stream-recv")
	stream, err := env.StreamClient().Connect(ctx)
	if err != nil {
		b.Fatalf("connect failed: %v", err)
	}
	defer stream.Close()

	// 启动接收 goroutine
	recvCh := make(chan struct{}, 10000)
	go func() {
		for {
			_, _, _, err := stream.Recv()
			if err != nil {
				return
			}
			recvCh <- struct{}{}
		}
	}()

	// 预热
	for range 10 {
		_ = stream.Send(ctx, StreamAPIEcho, []byte("warmup"))
		<-recvCh
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = stream.Send(ctx, StreamAPIEcho, []byte("recv"))
		<-recvCh
	}
}

// BenchmarkStreamRoundTrip 测量消息往返延迟
func BenchmarkStreamRoundTrip(b *testing.B) {
	if testing.Short() {
		b.Skip("skipping stream benchmark in short mode")
	}

	config := StreamBenchConfig()
	env, err := NewBenchEnv(config)
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	ctx := env.ContextWithObjectKey("stream-roundtrip")
	stream, err := env.StreamClient().Connect(ctx)
	if err != nil {
		b.Fatalf("connect failed: %v", err)
	}
	defer stream.Close()

	// 启动接收 goroutine
	recvCh := make(chan struct{}, 10000)
	go func() {
		for {
			_, _, _, err := stream.Recv()
			if err != nil {
				return
			}
			recvCh <- struct{}{}
		}
	}()

	// 预热
	for range 10 {
		_ = stream.Send(ctx, StreamAPIEcho, []byte("warmup"))
		<-recvCh
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		err := stream.Send(ctx, StreamAPIEcho, []byte("roundtrip"))
		if err != nil {
			b.Fatalf("send failed: %v", err)
		}
		<-recvCh
	}
}

// BenchmarkStreamThroughput 测量消息吞吐量
func BenchmarkStreamThroughput(b *testing.B) {
	if testing.Short() {
		b.Skip("skipping stream benchmark in short mode")
	}

	config := StreamBenchConfig()
	env, err := NewBenchEnv(config)
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	ctx := env.ContextWithObjectKey("stream-throughput")
	stream, err := env.StreamClient().Connect(ctx)
	if err != nil {
		b.Fatalf("connect failed: %v", err)
	}
	defer stream.Close()

	// 启动接收 goroutine 统计收到的消息数
	recvCount := 0
	done := make(chan struct{})
	go func() {
		for {
			_, _, _, err := stream.Recv()
			if err != nil {
				close(done)
				return
			}
			recvCount++
		}
	}()

	payload := []byte("throughput-test")

	b.ResetTimer()
	start := time.Now()
	for i := 0; i < b.N; i++ {
		_ = stream.Send(ctx, StreamAPIEcho, payload)
	}
	sendTime := time.Since(start)

	// 等待接收完成
	time.Sleep(100 * time.Millisecond)

	b.StopTimer()
	if sendTime > 0 {
		b.ReportMetric(float64(b.N)/sendTime.Seconds(), "msg/sec")
	}
}

// BenchmarkStreamParallelSend 测量并发发送性能
func BenchmarkStreamParallelSend(b *testing.B) {
	if testing.Short() {
		b.Skip("skipping stream benchmark in short mode")
	}

	config := StreamBenchConfig()
	env, err := NewBenchEnv(config)
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	// 创建多个连接
	numConns := 10
	streams := make([]interface {
		Send(context.Context, int32, []byte) error
	}, numConns)
	for i := range numConns {
		ctx := env.ContextWithObjectKey(fmt.Sprintf("stream-parallel-%d", i))
		stream, err := env.StreamClient().Connect(ctx)
		if err != nil {
			b.Fatalf("connect failed: %v", err)
		}
		defer stream.Close()
		streams[i] = stream
	}

	payload := []byte("parallel")

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			ctx := context.Background()
			_ = streams[i%numConns].Send(ctx, StreamAPIEcho, payload)
			i++
		}
	})
}

// BenchmarkStreamMultipleConnections 测量多连接到同一对象
func BenchmarkStreamMultipleConnections(b *testing.B) {
	if testing.Short() {
		b.Skip("skipping stream benchmark in short mode")
	}

	connectionCounts := []int{10, 50}

	for _, connCount := range connectionCounts {
		b.Run(fmt.Sprintf("conns=%d", connCount), func(b *testing.B) {
			config := StreamBenchConfig()
			env, err := NewBenchEnv(config)
			if err != nil {
				b.Fatalf("failed to create bench env: %v", err)
			}
			defer env.Close()

			// 预创建对象
			ctx := env.ContextWithObjectKey("stream-multi-conn")
			_, _ = env.Client().Echo(ctx, &testpb.EchoRequest{Message: "init"})

			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				// 创建连接
				streams := make([]interface {
					Send(context.Context, int32, []byte) error
					Close() error
				}, connCount)
				for j := range connCount {
					stream, err := env.StreamClient().Connect(ctx)
					if err != nil {
						b.Fatalf("connect failed: %v", err)
					}
					streams[j] = stream
				}

				b.StartTimer()

				// 每个连接发送消息
				var wg sync.WaitGroup
				for j := range connCount {
					wg.Add(1)
					go func(idx int) {
						defer wg.Done()
						_ = streams[idx].Send(context.Background(), StreamAPIEcho, []byte("multi"))
					}(j)
				}
				wg.Wait()

				b.StopTimer()

				// 关闭连接
				for j := range connCount {
					_ = streams[j].Close()
				}
			}
		})
	}
}

// BenchmarkStreamConnectionsPerObject 测量每对象连接数对性能的影响
func BenchmarkStreamConnectionsPerObject(b *testing.B) {
	if testing.Short() {
		b.Skip("skipping stream benchmark in short mode")
	}

	config := StreamBenchConfig()
	env, err := NewBenchEnv(config)
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	ctx := env.ContextWithObjectKey("stream-conn-per-obj")
	_, _ = env.Client().Echo(ctx, &testpb.EchoRequest{Message: "init"})

	connCounts := []int{1, 5, 10}

	for _, connCount := range connCounts {
		b.Run(fmt.Sprintf("conns=%d", connCount), func(b *testing.B) {
			// 创建连接
			streams := make([]interface {
				Send(context.Context, int32, []byte) error
				Close() error
			}, connCount)
			for j := range connCount {
				stream, err := env.StreamClient().Connect(ctx)
				if err != nil {
					b.Fatalf("connect failed: %v", err)
				}
				defer stream.Close()
				streams[j] = stream
			}

			payload := []byte("conn-test")

			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				// 轮流使用连接发送
				_ = streams[i%connCount].Send(context.Background(), StreamAPIEcho, payload)
			}
		})
	}
}

// BenchmarkStreamVsRPC 对比 Stream 和 RPC 性能
func BenchmarkStreamVsRPC(b *testing.B) {
	if testing.Short() {
		b.Skip("skipping stream benchmark in short mode")
	}

	b.Run("RPC", func(b *testing.B) {
		env, err := NewBenchEnv(DefaultBenchConfig())
		if err != nil {
			b.Fatalf("failed to create bench env: %v", err)
		}
		defer env.Close()

		ctx := env.ContextWithObjectKey("vs-rpc")
		// 预热
		for range 20 {
			_, _ = env.Client().Echo(ctx, &testpb.EchoRequest{Message: "warmup"})
		}

		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, _ = env.Client().Echo(ctx, &testpb.EchoRequest{Message: "test"})
		}
	})

	b.Run("Stream", func(b *testing.B) {
		config := StreamBenchConfig()
		env, err := NewBenchEnv(config)
		if err != nil {
			b.Fatalf("failed to create bench env: %v", err)
		}
		defer env.Close()

		ctx := env.ContextWithObjectKey("vs-stream")
		stream, err := env.StreamClient().Connect(ctx)
		if err != nil {
			b.Fatalf("connect failed: %v", err)
		}
		defer stream.Close()

		// 启动接收 goroutine
		recvCh := make(chan struct{}, 10000)
		go func() {
			for {
				_, _, _, err := stream.Recv()
				if err != nil {
					return
				}
				recvCh <- struct{}{}
			}
		}()

		// 预热
		for range 20 {
			_ = stream.Send(ctx, StreamAPIEcho, []byte("warmup"))
			<-recvCh
		}

		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_ = stream.Send(ctx, StreamAPIEcho, []byte("test"))
			<-recvCh
		}
	})
}

// BenchmarkStreamWithTraceId 测量带 TraceId 的开销
func BenchmarkStreamWithTraceId(b *testing.B) {
	if testing.Short() {
		b.Skip("skipping stream benchmark in short mode")
	}

	config := StreamBenchConfig()
	env, err := NewBenchEnv(config)
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	baseCtx := env.ContextWithObjectKey("stream-traceid")
	stream, err := env.StreamClient().Connect(baseCtx)
	if err != nil {
		b.Fatalf("connect failed: %v", err)
	}
	defer stream.Close()

	// 启动接收 goroutine
	recvCh := make(chan struct{}, 10000)
	go func() {
		for {
			_, _, _, err := stream.Recv()
			if err != nil {
				return
			}
			recvCh <- struct{}{}
		}
	}()

	payload := []byte("traceid-test")

	b.Run("without_traceid", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_ = stream.Send(context.Background(), StreamAPIEcho, payload)
			<-recvCh
		}
	})

	b.Run("with_traceid", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			ctx := sctx.WithTraceId(context.Background(), fmt.Sprintf("trace-%d", i))
			_ = stream.Send(ctx, StreamAPIEcho, payload)
			<-recvCh
		}
	})
}

// TestStreamMemoryPerConnection 测量每连接内存开销
// 这是资源测量测试，不依赖 b.N，使用 Test 前缀以精确控制运行次数
func TestStreamMemoryPerConnection(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping memory test in short mode")
	}

	connCounts := []int{100, 500}

	for _, connCount := range connCounts {
		t.Run(fmt.Sprintf("conns=%d", connCount), func(t *testing.T) {
			config := StreamBenchConfig()

			// GC and get baseline memory
			runtime.GC()
			var m1 runtime.MemStats
			runtime.ReadMemStats(&m1)

			env, err := NewBenchEnv(config)
			if err != nil {
				t.Fatalf("failed to create bench env: %v", err)
			}
			defer env.Close()

			// Create connections
			streams := make([]interface{ Close() error }, connCount)
			for j := range connCount {
				ctx := env.ContextWithObjectKey(fmt.Sprintf("stream-mem-%d", j))
				stream, err := env.StreamClient().Connect(ctx)
				if err != nil {
					t.Fatalf("connect failed: %v", err)
				}
				streams[j] = stream
			}

			// GC and get final memory
			runtime.GC()
			var m2 runtime.MemStats
			runtime.ReadMemStats(&m2)

			memPerConn := float64(m2.Alloc-m1.Alloc) / float64(connCount)
			t.Logf("Memory per connection: %.2f bytes (total: %d connections)", memPerConn, connCount)

			// Clean up
			for j := range connCount {
				_ = streams[j].Close()
			}
		})
	}
}

// BenchmarkStreamConcurrentConnect 测量并发连接建立性能
func BenchmarkStreamConcurrentConnect(b *testing.B) {
	if testing.Short() {
		b.Skip("skipping stream benchmark in short mode")
	}

	config := StreamBenchConfig()
	env, err := NewBenchEnv(config)
	if err != nil {
		b.Fatalf("failed to create bench env: %v", err)
	}
	defer env.Close()

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			ctx := env.ContextWithObjectKey(fmt.Sprintf("concurrent-connect-%d-%d", time.Now().UnixNano(), i))
			stream, err := env.StreamClient().Connect(ctx)
			if err != nil {
				b.Errorf("connect failed: %v", err)
				return
			}
			_ = stream.Close()
			i++
		}
	})
}
