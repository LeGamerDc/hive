// Package benchmark 提供 Hive 框架的性能基准测试环境。
//
// BenchEnv 在进程内拉起一套完整链路（Dispatcher + worker.Manager + gRPC server +
// 带 resolver/balancer/拦截器的 client），供各 benchmark 复用。
//
// # 基本用法
//
//	env, err := NewBenchEnv(DefaultBenchConfig())
//	if err != nil {
//	    b.Fatal(err)
//	}
//	defer env.Close()
//
//	ctx := env.ContextWithObjectKey("obj-1")
//	b.ResetTimer()
//	for range b.N {
//	    _, _ = env.Client().Echo(ctx, req)
//	}
//
// 注意 NewBenchEnv 的初始化（gRPC 连接、resolver、balancer 就绪）需要几十毫秒，
// 务必在 b.ResetTimer() 之前完成，并使用较长的 -benchtime。
//
// # 四种预置配置
//
//   - DefaultBenchConfig：Stateless，无 Stream。测框架自身开销的基线。
//   - StatefulBenchConfig：Stateful + 无延迟 mock 锁。
//   - StatefulBenchConfigWithLockDelay(d)：Stateful + 每个锁操作注入 d 延迟，
//     用于扫描"锁服务延迟如何传导到对象创建"。
//   - StreamBenchConfig：Stateless + 启用 Stream Server，
//     之后用 env.StreamClient() 取 stream 客户端。
//
// 需要更细的控制时直接构造 BenchConfig，例如只给 Acquire 注入延迟：
//
//	env, err := NewBenchEnv(&BenchConfig{
//	    Stateless:    false,
//	    AcquireDelay: 500 * time.Microsecond,
//	})
//
// Stateful 配置使用内置的 mock 锁（benchLock），不连真 Redis——
// 这样锁延迟是可控变量而非环境噪声。env.LockStats() 返回
// acquire/release/refresh 的调用次数，可用 b.ReportMetric 报告为
// lock_ops/req 之类的自定义指标；env.ResetLockStats() 在计时前清零。
//
// # 自定义指标
//
// Go 默认只报 ns/op 与 B/op，不足以描述"每对象成本"。本包的 benchmark 通过
// b.ReportMetric 额外报告 bytes/object、goroutines/object、framework_goroutines、
// lock_acquires/op、lock_ops/req、msg/sec、connections/object、bytes/msg。
//
// 设计意图与实测结果见 README.md。
package benchmark

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/legamerdc/hive/balancer"
	sctx "github.com/legamerdc/hive/context"
	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/dispatcher"
	"github.com/legamerdc/hive/provider"
	"github.com/legamerdc/hive/resolver"
	"github.com/legamerdc/hive/standards"
	"github.com/legamerdc/hive/standards/lock"
	"github.com/legamerdc/hive/standards/node"
	"github.com/legamerdc/hive/standards/worker"
	"github.com/legamerdc/hive/standards/worker3"
	"github.com/legamerdc/hive/stream"
	"github.com/legamerdc/hive/tests"
	"github.com/legamerdc/hive/tests/testpb"

	mclient "github.com/legamerdc/hive/middleware/client"
	mserver "github.com/legamerdc/hive/middleware/server"

	"github.com/go-redis/redis/v8"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var errObjectNotFound = errors.New("object not found in context")

const (
	// DefaultNamespace 默认命名空间
	DefaultNamespace = "bench-ns"

	// DefaultRedisAddr 默认 Redis 地址
	DefaultRedisAddr = "127.0.0.1:6379"

	// DefaultLockPrefix 默认锁前缀
	DefaultLockPrefix = "hive-bench-lock"

	// StreamAPIEcho Stream Echo API
	StreamAPIEcho int32 = 1
)

// BenchConfig 测试配置
type BenchConfig struct {
	// Stateless 是否使用无状态模式
	Stateless bool

	// EnableStream 是否启用 Stream Server
	EnableStream bool

	// WorkerQueueSize Worker 队列大小
	WorkerQueueSize int

	// WorkerHashMax Worker 哈希分片数
	WorkerHashMax int

	// Namespace 命名空间
	Namespace string

	// AcquireDelay 模拟锁获取延迟
	AcquireDelay time.Duration

	// ReleaseDelay 模拟锁释放延迟
	ReleaseDelay time.Duration

	// RefreshDelay 模拟锁刷新延迟
	RefreshDelay time.Duration

	// TickDuration Tick 间隔
	TickDuration time.Duration

	// EvictDuration 淘汰检查间隔
	EvictDuration time.Duration

	// EvictMaxIdleTime 最大空闲时间
	EvictMaxIdleTime time.Duration

	// EvictMaxObjects 最大对象数
	EvictMaxObjects int

	// BeginDestroyTimeout 销毁超时
	BeginDestroyTimeout time.Duration
}

// DefaultBenchConfig 返回默认测试配置（Stateless 模式）
func DefaultBenchConfig() *BenchConfig {
	return &BenchConfig{
		Stateless:           true,
		EnableStream:        false,
		WorkerQueueSize:     1024,
		WorkerHashMax:       37,
		Namespace:           DefaultNamespace,
		BeginDestroyTimeout: 5 * time.Second,
	}
}

// StatefulBenchConfig 返回 Stateful 模式配置
func StatefulBenchConfig() *BenchConfig {
	return &BenchConfig{
		Stateless:           false,
		EnableStream:        false,
		WorkerQueueSize:     1024,
		WorkerHashMax:       37,
		Namespace:           DefaultNamespace,
		BeginDestroyTimeout: 5 * time.Second,
	}
}

// StatefulBenchConfigWithLockDelay 返回带锁延迟的 Stateful 模式配置
func StatefulBenchConfigWithLockDelay(delay time.Duration) *BenchConfig {
	return &BenchConfig{
		Stateless:           false,
		EnableStream:        false,
		WorkerQueueSize:     1024,
		WorkerHashMax:       37,
		Namespace:           DefaultNamespace,
		AcquireDelay:        delay,
		ReleaseDelay:        delay,
		RefreshDelay:        delay,
		BeginDestroyTimeout: 5 * time.Second,
	}
}

// StreamBenchConfig 返回带 Stream 的配置
func StreamBenchConfig() *BenchConfig {
	return &BenchConfig{
		Stateless:           true,
		EnableStream:        true,
		WorkerQueueSize:     1024,
		WorkerHashMax:       37,
		Namespace:           DefaultNamespace,
		BeginDestroyTimeout: 5 * time.Second,
	}
}

// BenchEnv Benchmark 测试环境
type BenchEnv struct {
	config      *BenchConfig
	ctx         context.Context
	cancel      context.CancelFunc
	node        *node.Node
	dispatcher  *dispatcher.Dispatcher
	grpcServer  *grpc.Server
	listener    net.Listener
	clientCC    *grpc.ClientConn
	client      testpb.TestServiceClient
	etcdEnv     *tests.EtcdTestEnv
	discovery   *standards.EtcdNodeDiscovery // 用于 client resolver
	lock        provider.DistributedLockI
	redisClient *redis.Client // 真实 Redis 锁的客户端句柄，Close 时关闭并复用做清理
	objectInit  *BenchObjectInit
	service     *BenchServiceImpl

	// 锁统计
	lockAcquireCount atomic.Int64
	lockReleaseCount atomic.Int64
	lockRefreshCount atomic.Int64
}

// NewBenchEnv 创建测试环境
func NewBenchEnv(config *BenchConfig) (*BenchEnv, error) {
	if config == nil {
		config = DefaultBenchConfig()
	}
	ctx, cancel := context.WithCancel(context.Background())

	env := &BenchEnv{
		config: config,
		ctx:    ctx,
		cancel: cancel,
	}

	if err := env.setup(); err != nil {
		cancel()
		return nil, err
	}

	return env, nil
}

// setup 设置测试环境
func (e *BenchEnv) setup() error {
	// Create listener
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return fmt.Errorf("failed to create listener: %w", err)
	}
	e.listener = listener

	addr := listener.Addr().String()

	// Initialize etcd environment
	etcdEnv, err := tests.NewEtcdTestEnv(tests.DefaultEtcdAddr, tests.BenchmarkWatchPrefix)
	if err != nil {
		return fmt.Errorf("etcd not available at %s: %w", tests.DefaultEtcdAddr, err)
	}
	e.etcdEnv = etcdEnv

	// Create node with prefix
	e.node = etcdEnv.NewNodeWithPrefix("bench-node-0", addr)

	// 为 client resolver 创建独立的 discovery 实例
	e.discovery = etcdEnv.CopyDiscovery()

	// Register node to etcd
	if regErr := etcdEnv.RegisterNode(e.ctx, e.node); regErr != nil {
		return fmt.Errorf("failed to register node: %w", regErr)
	}

	// Create lock if stateful mode.
	// Default is the real Redis lock. The benchLock mock is used ONLY when the
	// benchmark explicitly configures lock delays — a benchmark that measures
	// framework overhead needs deterministic, controllable lock latency rather
	// than network-dependent Redis timing, which a real lock cannot provide.
	if !e.config.Stateless {
		if e.config.AcquireDelay > 0 || e.config.ReleaseDelay > 0 || e.config.RefreshDelay > 0 {
			e.lock = &benchLock{
				acquireDelay: e.config.AcquireDelay,
				releaseDelay: e.config.ReleaseDelay,
				refreshDelay: e.config.RefreshDelay,
				env:          e,
			}
		} else {
			// Use real Redis lock; keep the client handle so Close can close it
			// (and reuse it for key cleanup) instead of leaking it.
			redisClient := redis.NewClient(&redis.Options{
				Addr: DefaultRedisAddr,
			})
			pingCtx, pingCancel := context.WithTimeout(e.ctx, 2*time.Second)
			defer pingCancel()
			if pingErr := redisClient.Ping(pingCtx).Err(); pingErr != nil {
				_ = redisClient.Close()
				return fmt.Errorf("redis not available at %s: %w", DefaultRedisAddr, pingErr)
			}
			e.redisClient = redisClient
			e.lock = lock.New(redisClient, DefaultLockPrefix)
		}
	}

	// Create object initializer
	e.objectInit = &BenchObjectInit{env: e}

	// Create worker manager creator
	workerCreator := func(factory core.ManagedObjectFactory) provider.WorkerManagerI {
		// HIVE_TEST_WORKER=worker3 时改用 standards/worker3，便于同一套基准对比两种实现。
		if os.Getenv("HIVE_TEST_WORKER") == "worker3" {
			return worker3.New(factory, func(c *worker3.Config) {
				c.QueueSize = e.config.WorkerQueueSize
				c.HashMax = e.config.WorkerHashMax
				c.TickDuration = e.config.TickDuration
				c.EvictDuration = e.config.EvictDuration
				c.EvictMaxIdleTime = e.config.EvictMaxIdleTime
				c.EvictMaxObjects = e.config.EvictMaxObjects
				c.BeginDestroyTimeout = e.config.BeginDestroyTimeout
			})
		}
		return worker.New(&worker.Config{
			ObjectFactory:       factory,
			QueueSize:           e.config.WorkerQueueSize,
			HashMax:             e.config.WorkerHashMax,
			TickDuration:        e.config.TickDuration,
			EvictDuration:       e.config.EvictDuration,
			EvictMaxIdleTime:    e.config.EvictMaxIdleTime,
			EvictMaxObjects:     e.config.EvictMaxObjects,
			BeginDestroyTimeout: e.config.BeginDestroyTimeout,
		})
	}

	// 为 server 创建独立的 discovery 实例
	serverDiscovery := etcdEnv.CopyDiscovery()

	// Create dispatcher options
	var opts []dispatcher.Option
	opts = append(opts, dispatcher.WithWorkerManagerCreator(workerCreator))
	opts = append(opts, dispatcher.WithObjectInit(e.objectInit))

	if !e.config.Stateless {
		opts = append(opts, dispatcher.WithStateful(serverDiscovery, e.node, e.lock))
	}

	// Create dispatcher
	d, err := dispatcher.NewDispatcher(e.ctx, opts...)
	if err != nil {
		return fmt.Errorf("failed to create dispatcher: %w", err)
	}
	e.dispatcher = d

	// Create gRPC server
	e.grpcServer = grpc.NewServer(
		grpc.ChainUnaryInterceptor(
			mserver.ObjectDispatcherUnaryInterceptor(d),
		),
	)

	// Create and register service
	e.service = &BenchServiceImpl{env: e}
	testpb.RegisterTestServiceServer(e.grpcServer, e.service)

	// Bind stream server if enabled
	if e.config.EnableStream {
		stream.BindStreamServer(e.grpcServer, d, nil)
	}

	// Start server
	go func() {
		_ = e.grpcServer.Serve(listener)
	}()

	// Create client connection
	if clientErr := e.setupClient(); clientErr != nil {
		return clientErr
	}

	// Wait for connection ready
	e.waitForConnectionReady()

	return nil
}

// setupClient 设置客户端
func (e *BenchEnv) setupClient() error {
	// Create resolver builder
	resolverBuilder := resolver.NewBuilder(e.discovery)

	// Create dial options
	dialOpts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithResolvers(resolverBuilder),
		grpc.WithDefaultServiceConfig(
			fmt.Sprintf(`{"loadBalancingPolicy":"%s"}`, balancer.StatefulKetamaName),
		),
		grpc.WithChainUnaryInterceptor(
			mclient.AttachNsUnaryInterceptor(e.config.Namespace),
			mclient.InjectMetadataUnaryInterceptor(),
		),
		grpc.WithStreamInterceptor(
			mclient.InjectMetadataStreamInterceptor(),
		),
	}

	// Create client connection
	conn, err := grpc.NewClient(
		fmt.Sprintf("%s:///hive", resolver.Scheme),
		dialOpts...,
	)
	if err != nil {
		return fmt.Errorf("failed to create client connection: %w", err)
	}

	e.clientCC = conn
	e.client = testpb.NewTestServiceClient(conn)
	return nil
}

// waitForConnectionReady 等待连接就绪
func (e *BenchEnv) waitForConnectionReady() {
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(e.ctx, 200*time.Millisecond)
		testCtx := sctx.WithNsAndObjectKey(ctx, e.config.Namespace, "__health_check__")
		_, err := e.client.Echo(testCtx, &testpb.EchoRequest{Message: "ping"})
		cancel()
		if err == nil {
			time.Sleep(50 * time.Millisecond)
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// Close 关闭测试环境
func (e *BenchEnv) Close() {
	if e.clientCC != nil {
		_ = e.clientCC.Close()
	}
	if e.grpcServer != nil {
		e.grpcServer.GracefulStop()
	}
	if e.dispatcher != nil {
		e.dispatcher.Close()
	}
	if e.listener != nil {
		_ = e.listener.Close()
	}
	// Stop client discovery
	if e.discovery != nil {
		e.discovery.Stop()
	}
	// Cleanup etcd environment
	if e.etcdEnv != nil {
		e.etcdEnv.Cleanup()
	}
	e.cancel()

	// Clean up Redis lock keys using the same client created in setup, then close it.
	if e.redisClient != nil {
		cleanCtx := context.Background()
		if keys, _ := e.redisClient.Keys(cleanCtx, DefaultLockPrefix+":*").Result(); len(keys) > 0 {
			e.redisClient.Del(cleanCtx, keys...)
		}
		_ = e.redisClient.Close()
		e.redisClient = nil
	}
}

// Context 返回测试上下文
func (e *BenchEnv) Context() context.Context {
	return e.ctx
}

// Client 返回测试客户端
func (e *BenchEnv) Client() testpb.TestServiceClient {
	return e.client
}

// ClientConn 返回 gRPC 客户端连接
func (e *BenchEnv) ClientConn() *grpc.ClientConn {
	return e.clientCC
}

// Dispatcher 返回 Dispatcher
func (e *BenchEnv) Dispatcher() *dispatcher.Dispatcher {
	return e.dispatcher
}

// Namespace 返回命名空间
func (e *BenchEnv) Namespace() string {
	return e.config.Namespace
}

// ContextWithObjectKey 返回带有 objectKey 的 context
func (e *BenchEnv) ContextWithObjectKey(objectKey string) context.Context {
	return sctx.WithNsAndObjectKey(e.ctx, e.config.Namespace, objectKey)
}

// LockStats 返回锁操作统计
func (e *BenchEnv) LockStats() (acquire, release, refresh int64) {
	return e.lockAcquireCount.Load(), e.lockReleaseCount.Load(), e.lockRefreshCount.Load()
}

// ResetLockStats 重置锁操作统计
func (e *BenchEnv) ResetLockStats() {
	e.lockAcquireCount.Store(0)
	e.lockReleaseCount.Store(0)
	e.lockRefreshCount.Store(0)
}

// StreamClient 返回 Stream 客户端
func (e *BenchEnv) StreamClient() *stream.Client {
	return stream.NewClient(e.clientCC)
}

// WorkerManager 返回 WorkerManager
func (e *BenchEnv) WorkerManager() provider.WorkerManagerI {
	return e.dispatcher.GetWorkerManager()
}

// ===== Benchmark Lock =====

type benchLock struct {
	acquireDelay time.Duration
	releaseDelay time.Duration
	refreshDelay time.Duration
	env          *BenchEnv
}

func (l *benchLock) Acquire(ns, objectKey, oldHolder, newHolder string, expire time.Duration) (bool, error) {
	l.env.lockAcquireCount.Add(1)
	if l.acquireDelay > 0 {
		time.Sleep(l.acquireDelay)
	}
	return true, nil
}

func (l *benchLock) Release(ns, objectKey, holder string) (bool, error) {
	l.env.lockReleaseCount.Add(1)
	if l.releaseDelay > 0 {
		time.Sleep(l.releaseDelay)
	}
	return true, nil
}

func (l *benchLock) Refresh(ns, objectKey, holder string, expire time.Duration) (bool, error) {
	l.env.lockRefreshCount.Add(1)
	if l.refreshDelay > 0 {
		time.Sleep(l.refreshDelay)
	}
	return true, nil
}

func (l *benchLock) GetHolder(ns, objectKey string) (holder string, err error) {
	return l.env.node.RegisterKey(), nil
}

var _ provider.DistributedLockI = (*benchLock)(nil)

// ===== Benchmark Object =====

// BenchObject Benchmark 测试对象
type BenchObject struct {
	ns         string
	key        string
	counter    atomic.Int64
	createTime time.Time
	destroyed  atomic.Bool
	tickCount  atomic.Int64
	lastTickMs atomic.Int64

	// Stream 相关
	ss          core.ServerStream
	msgReceived atomic.Int64
	msgSent     atomic.Int64
}

// Destroy 实现 core.ObjectI
func (o *BenchObject) Destroy(ns, objectKey string, reason core.CloseReason) error {
	o.destroyed.Store(true)
	return nil
}

// Tick 实现 core.ObjectI
func (o *BenchObject) Tick(tickCount int64, nowMilli int64) error {
	o.tickCount.Store(tickCount)
	o.lastTickMs.Store(nowMilli)
	return nil
}

// OnConnect 实现 core.ObjectI
func (o *BenchObject) OnConnect(ss core.ServerStream) core.ObjectStreamHandler {
	o.ss = ss
	return &BenchStreamHandler{
		object: o,
		ss:     ss,
	}
}

// BenchStreamHandler Benchmark Stream 处理器
type BenchStreamHandler struct {
	object *BenchObject
	ss     core.ServerStream
}

// Handle 实现 core.ObjectStreamHandler
func (h *BenchStreamHandler) Handle(ctx context.Context, api int32, data []byte) {
	h.object.msgReceived.Add(1)
	switch api {
	case StreamAPIEcho:
		// Echo back
		if err := h.ss.Send(context.Background(), api, data); err == nil {
			h.object.msgSent.Add(1)
		}
	}
}

// Disconnect 实现 core.ObjectStreamHandler
func (h *BenchStreamHandler) Disconnect() {
}

// BenchObjectInit Benchmark 对象初始化器
type BenchObjectInit struct {
	env *BenchEnv
}

// InitObject 实现 core.ObjectInitI
func (i *BenchObjectInit) InitObject(ns, objectKey string) (core.ObjectI, error) {
	return &BenchObject{
		ns:         ns,
		key:        objectKey,
		createTime: time.Now(),
	}, nil
}

// BenchServiceImpl Benchmark 测试服务实现
type BenchServiceImpl struct {
	testpb.UnimplementedTestServiceServer
	env *BenchEnv
}

// Echo 实现 TestService.Echo
func (s *BenchServiceImpl) Echo(
	ctx context.Context, req *testpb.EchoRequest,
) (*testpb.EchoResponse, error) {
	obj := sctx.GetObject(ctx)
	if obj == nil {
		return nil, errObjectNotFound
	}
	testObj := obj.(*BenchObject)
	return &testpb.EchoResponse{
		Message:   req.Message,
		ObjectKey: testObj.key,
		Namespace: testObj.ns,
	}, nil
}

// GetCounter 实现 TestService.GetCounter
func (s *BenchServiceImpl) GetCounter(
	ctx context.Context, req *testpb.GetCounterRequest,
) (*testpb.GetCounterResponse, error) {
	obj := sctx.GetObject(ctx)
	if obj == nil {
		return nil, errObjectNotFound
	}
	testObj := obj.(*BenchObject)
	return &testpb.GetCounterResponse{
		Value:     testObj.counter.Load(),
		ObjectKey: testObj.key,
	}, nil
}

// IncrCounter 实现 TestService.IncrCounter
func (s *BenchServiceImpl) IncrCounter(
	ctx context.Context, req *testpb.IncrCounterRequest,
) (*testpb.IncrCounterResponse, error) {
	obj := sctx.GetObject(ctx)
	if obj == nil {
		return nil, errObjectNotFound
	}
	testObj := obj.(*BenchObject)
	return &testpb.IncrCounterResponse{
		Value:     testObj.counter.Add(req.Delta),
		ObjectKey: testObj.key,
	}, nil
}

// Sleep 实现 TestService.Sleep
func (s *BenchServiceImpl) Sleep(
	ctx context.Context, req *testpb.SleepRequest,
) (*testpb.SleepResponse, error) {
	obj := sctx.GetObject(ctx)
	if obj == nil {
		return nil, errObjectNotFound
	}
	testObj := obj.(*BenchObject)
	time.Sleep(time.Duration(req.DurationMs) * time.Millisecond)
	return &testpb.SleepResponse{
		ObjectKey: testObj.key,
	}, nil
}

// GetTickInfo 实现 TestService.GetTickInfo
func (s *BenchServiceImpl) GetTickInfo(
	ctx context.Context, req *testpb.GetTickInfoRequest,
) (*testpb.GetTickInfoResponse, error) {
	obj := sctx.GetObject(ctx)
	if obj == nil {
		return nil, errObjectNotFound
	}
	testObj := obj.(*BenchObject)
	return &testpb.GetTickInfoResponse{
		TickCount:  testObj.tickCount.Load(),
		LastTickMs: testObj.lastTickMs.Load(),
		ObjectKey:  testObj.key,
	}, nil
}

// GetObjectInfo 实现 TestService.GetObjectInfo
func (s *BenchServiceImpl) GetObjectInfo(
	ctx context.Context, req *testpb.GetObjectInfoRequest,
) (*testpb.GetObjectInfoResponse, error) {
	obj := sctx.GetObject(ctx)
	if obj == nil {
		return nil, errObjectNotFound
	}
	testObj := obj.(*BenchObject)
	return &testpb.GetObjectInfoResponse{
		ObjectKey:    testObj.key,
		Namespace:    testObj.ns,
		CreateTimeMs: testObj.createTime.UnixMilli(),
		Counter:      testObj.counter.Load(),
		Destroyed:    testObj.destroyed.Load(),
		MsgReceived:  testObj.msgReceived.Load(),
		MsgSent:      testObj.msgSent.Load(),
	}, nil
}

// ===== Helper Functions =====

// createObjectsConcurrently 并发创建对象
func createObjectsConcurrently(env *BenchEnv, count int, concurrency int) {
	if concurrency <= 0 {
		concurrency = 10
	}
	sem := make(chan struct{}, concurrency)
	var wg sync.WaitGroup
	for i := range count {
		wg.Add(1)
		sem <- struct{}{}
		go func(idx int) {
			defer func() {
				<-sem
				wg.Done()
			}()
			ctx := env.ContextWithObjectKey(fmt.Sprintf("bench-obj-%d", idx))
			ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			_, _ = env.Client().Echo(ctx, &testpb.EchoRequest{Message: "init"})
		}(i)
	}
	wg.Wait()
}
