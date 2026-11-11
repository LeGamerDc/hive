package integration

import (
	"context"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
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
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// WorkerImplEnv 选择被测的 WorkerManager 实现：未设置或 "worker" 为 standards/worker，
// "worker3" 为 standards/worker3。同一套用例对两种实现都应通过。
const WorkerImplEnv = "HIVE_TEST_WORKER"

// usingWorker3 报告本次运行是否以 standards/worker3 作为 WorkerManager。
func usingWorker3() bool { return os.Getenv(WorkerImplEnv) == "worker3" }

const (
	// DefaultNamespace 默认命名空间
	DefaultNamespace = "test-ns"

	// DefaultRedisAddr 默认 Redis 地址
	DefaultRedisAddr = "127.0.0.1:6379"

	// DefaultLockPrefix 默认锁前缀
	DefaultLockPrefix = "hive-test-lock"

	// StreamAPIEcho Stream Echo API
	StreamAPIEcho int32 = 1
	// StreamAPIBroadcast Stream Broadcast API
	StreamAPIBroadcast int32 = 2
	// StreamAPIIncIf 条件递增 API
	StreamAPIIncIf int32 = 3
	// StreamAPIPanic Stream Panic API
	StreamAPIPanic int32 = 99

	// ObjectInitDelay Init 模拟耗时
	ObjectInitDelay = 500 * time.Millisecond
	// ObjectDestroyDelay Destroy 模拟耗时
	ObjectDestroyDelay = 500 * time.Millisecond

	// panicInitPrefix 触发 InitObject panic 的 objectKey 前缀
	panicInitPrefix = "panic-init-"
	// panicDestroyPrefix 触发 Destroy panic 的 objectKey 前缀
	panicDestroyPrefix = "panic-destroy-"
	// panicTickPrefix 触发 Tick panic 的 objectKey 前缀
	panicTickPrefix = "panic-tick-"
	// panicOnConnectPrefix 触发 OnConnect panic 的 objectKey 前缀
	panicOnConnectPrefix = "panic-onconnect-"
	// closeTickPrefix 让对象在第一次 Tick 时返回 core.CloseObject(nil) 的 objectKey 前缀
	closeTickPrefix = "close-tick-"

	// EchoCloseOK 让 Echo 返回正常响应并请求关闭对象（core.CloseObject(nil)）
	EchoCloseOK = "close-object:ok"
	// EchoCloseRetry 让 Echo 返回 core.CloseObject(core.ErrRetry)：客户端重试，打到重建后的新实例。
	// 每次 ArmCloseRetry 只生效一次，否则重建的实例会再次请求关闭。
	EchoCloseRetry = "close-object:retry"
)

// TestConfig 测试配置
type TestConfig struct {
	// ServerCount 服务器节点数量
	ServerCount int

	// Namespace 命名空间
	Namespace string

	// WorkerQueueSize Worker 队列大小
	WorkerQueueSize int

	// WorkerHashMax Worker 哈希分片数
	WorkerHashMax int

	// Stateless 是否使用无状态模式
	Stateless bool

	// EnableStream 是否启用 Stream Server
	EnableStream bool

	// EnableHostStream 是否启用 Host Stream Server
	EnableHostStream bool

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

	// InitBackoff Init 退避策略（仅 worker3）
	InitBackoff func(key core.ObjectKey, failures int, err error) time.Duration
}

// DefaultTestConfig 返回默认测试配置
func DefaultTestConfig() *TestConfig {
	return &TestConfig{
		ServerCount:         1,
		Namespace:           DefaultNamespace,
		WorkerQueueSize:     1024,
		WorkerHashMax:       37,
		Stateless:           false,
		EnableStream:        true,
		TickDuration:        0, // disabled
		EvictDuration:       0, // disabled
		EvictMaxIdleTime:    0,
		EvictMaxObjects:     0,
		BeginDestroyTimeout: 5 * time.Second,
	}
}

// TestEnv 测试环境
type TestEnv struct {
	t        *testing.T
	config   *TestConfig
	ctx      context.Context
	cancel   context.CancelFunc
	servers  []*TestServer
	clientCC *grpc.ClientConn
	client   testpb.TestServiceClient

	// etcd 组件
	etcdEnv   *tests.EtcdTestEnv
	discovery *standards.EtcdNodeDiscovery // 用于 client resolver
	lock      provider.DistributedLockI

	// Object tracking
	createdObjects sync.Map // objectKey -> *TestObject

	// panicInitUntil 存储 objectKey -> time.Time，InitObject 在该时间之前会 panic
	panicInitUntil sync.Map

	// initCalls 存储 objectKey -> *atomic.Int64，InitObject 被调用的次数（含失败的）
	initCalls sync.Map

	// closeRetryArmed 为 true 时，下一次 EchoCloseRetry 返回关闭标记
	closeRetryArmed atomic.Bool

	nextServerIdx int // 全局递增的节点索引，避免 AddServer/RemoveServer 后 key 冲突
}

// TestServer 测试服务器
type TestServer struct {
	env        *TestEnv
	node       *node.Node
	dispatcher *dispatcher.Dispatcher
	grpcServer *grpc.Server
	listener   net.Listener
	service    *TestServiceImpl
}

// NewTestEnv 创建测试环境
func NewTestEnv(t *testing.T, config *TestConfig) *TestEnv {
	if config == nil {
		config = DefaultTestConfig()
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &TestEnv{
		t:       t,
		config:  config,
		ctx:     ctx,
		cancel:  cancel,
		servers: make([]*TestServer, 0, config.ServerCount),
	}
}

// Setup 设置测试环境
func (e *TestEnv) Setup() {
	// Initialize Redis lock if not stateless
	if !e.config.Stateless {
		redisClient := redis.NewClient(&redis.Options{
			Addr: DefaultRedisAddr,
		})
		// Test Redis connection
		ctx, cancel := context.WithTimeout(e.ctx, 2*time.Second)
		defer cancel()
		if err := redisClient.Ping(ctx).Err(); err != nil {
			e.t.Skipf("Redis not available at %s: %v", DefaultRedisAddr, err)
		}
		// Clean stale locks from previous test runs that may have crashed
		staleKeys, _ := redisClient.Keys(ctx, DefaultLockPrefix+":*").Result()
		if len(staleKeys) > 0 {
			redisClient.Del(ctx, staleKeys...)
		}
		e.lock = lock.New(redisClient, DefaultLockPrefix)
	}

	// Initialize etcd environment
	etcdEnv, err := tests.NewEtcdTestEnv(tests.DefaultEtcdAddr, tests.IntegrationWatchPrefix)
	if err != nil {
		e.t.Skipf("etcd not available at %s: %v", tests.DefaultEtcdAddr, err)
	}
	e.etcdEnv = etcdEnv

	// 为 client resolver 创建独立的 discovery 实例
	e.discovery = etcdEnv.CopyDiscovery()

	// Create servers
	for i := 0; i < e.config.ServerCount; i++ {
		server := e.createServer()
		e.servers = append(e.servers, server)
	}

	// Create client connection
	e.setupClient()

	// Wait for client connection to be ready
	e.waitForConnectionReady()
}

// createServer 创建测试服务器
func (e *TestEnv) createServer() *TestServer {
	idx := e.nextServerIdx
	e.nextServerIdx++

	// Find available port
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(e.t, err)

	addr := listener.Addr().String()
	nodeKey := fmt.Sprintf("test-node-%d", idx)
	// 使用带有 prefix 的节点 key，确保注册到正确的 etcd 路径
	n := e.etcdEnv.NewNodeWithPrefix(nodeKey, addr)

	// Create worker manager creator
	workerCreator := func(factory core.ManagedObjectFactory) provider.WorkerManagerI {
		if usingWorker3() {
			return worker3.New(factory, func(c *worker3.Config) {
				c.QueueSize = e.config.WorkerQueueSize
				c.HashMax = e.config.WorkerHashMax
				c.TickDuration = e.config.TickDuration
				c.EvictDuration = e.config.EvictDuration
				c.EvictMaxIdleTime = e.config.EvictMaxIdleTime
				c.EvictMaxObjects = e.config.EvictMaxObjects
				c.BeginDestroyTimeout = e.config.BeginDestroyTimeout
				c.InitBackoff = e.config.InitBackoff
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

	// Create object initializer
	objectInit := &TestObjectInit{env: e}

	// 为每个 server 创建独立的 discovery 实例
	serverDiscovery := e.etcdEnv.CopyDiscovery()

	// Create dispatcher options
	var opts []dispatcher.Option
	opts = append(opts, dispatcher.WithWorkerManagerCreator(workerCreator))
	opts = append(opts, dispatcher.WithObjectInit(objectInit))

	if !e.config.Stateless {
		opts = append(opts, dispatcher.WithStateful(serverDiscovery, n, e.lock))
	}

	// Create dispatcher
	d, err := dispatcher.NewDispatcher(e.ctx, opts...)
	require.NoError(e.t, err)

	// Create gRPC server
	grpcServer := grpc.NewServer(
		grpc.ChainUnaryInterceptor(
			mserver.ObjectDispatcherUnaryInterceptor(d),
		),
	)

	// Create and register test service
	service := &TestServiceImpl{env: e}
	testpb.RegisterTestServiceServer(grpcServer, service)

	// Bind stream server if enabled
	if e.config.EnableStream || e.config.EnableHostStream {
		var objectConnector core.StreamConnector
		var hostConnector core.StreamConnector
		if e.config.EnableStream {
			objectConnector = d
		}
		if e.config.EnableHostStream {
			hostConnector = &testHostEchoConnector{}
		}
		stream.BindStreamServer(grpcServer, objectConnector, hostConnector)
	}

	// Register node to etcd
	err = e.etcdEnv.RegisterNode(e.ctx, n)
	require.NoError(e.t, err)

	// Start server
	go func() {
		_ = grpcServer.Serve(listener)
	}()

	return &TestServer{
		env:        e,
		node:       n,
		dispatcher: d,
		grpcServer: grpcServer,
		listener:   listener,
		service:    service,
	}
}

// setupClient 设置客户端
func (e *TestEnv) setupClient() {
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
			mclient.NodeErrRetryUnaryInterceptor(),
		),
		grpc.WithChainStreamInterceptor(
			mclient.InjectMetadataStreamInterceptor(),
			mclient.NodeErrRetryStreamInterceptor(),
		),
	}

	// Create client connection
	conn, err := grpc.NewClient(
		fmt.Sprintf("%s:///hive", resolver.Scheme),
		dialOpts...,
	)
	require.NoError(e.t, err)

	e.clientCC = conn
	e.client = testpb.NewTestServiceClient(conn)
}

// waitForConnectionReady 等待客户端连接就绪
func (e *TestEnv) waitForConnectionReady() {
	// Wait for the resolver to update addresses and connections to be established
	// Try a simple operation with retries
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		// Init takes 500ms, use 2s timeout per attempt
		ctx, cancel := context.WithTimeout(e.ctx, 2*time.Second)
		testCtx := sctx.WithNsAndObjectKey(ctx, e.config.Namespace, "__health_check__")
		_, err := e.client.Echo(testCtx, &testpb.EchoRequest{Message: "ping"})
		cancel()
		if err == nil {
			time.Sleep(50 * time.Millisecond)
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	e.t.Logf("Warning: connection may not be fully ready after timeout")
}

// Cleanup 清理测试环境
func (e *TestEnv) Cleanup() {
	// Close client connection
	if e.clientCC != nil {
		_ = e.clientCC.Close()
	}

	// Stop servers: close dispatcher first to drain objects/streams, then stop gRPC.
	// GracefulStop has a hard timeout to prevent hanging if streams aren't closed properly.
	for _, server := range e.servers {
		server.dispatcher.Close()
		done := make(chan struct{})
		go func(gs *grpc.Server) {
			gs.GracefulStop()
			close(done)
		}(server.grpcServer)
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			e.t.Log("WARNING: GracefulStop timed out, forcing Stop")
			server.grpcServer.Stop()
		}
		_ = server.listener.Close()
	}

	// Stop client discovery
	if e.discovery != nil {
		e.discovery.Stop()
	}

	// Cleanup etcd environment (includes stopping all registrations and server discoveries)
	if e.etcdEnv != nil {
		e.etcdEnv.Cleanup()
	}

	// Cancel context
	e.cancel()

	// Clean up Redis lock keys
	if !e.config.Stateless {
		redisClient := redis.NewClient(&redis.Options{
			Addr: DefaultRedisAddr,
		})
		defer redisClient.Close()
		// Delete all test lock keys
		ctx := context.Background()
		keys, _ := redisClient.Keys(ctx, DefaultLockPrefix+":*").Result()
		if len(keys) > 0 {
			redisClient.Del(ctx, keys...)
		}
	}
}

// Context 返回测试上下文
func (e *TestEnv) Context() context.Context {
	return e.ctx
}

// Client 返回测试客户端
func (e *TestEnv) Client() testpb.TestServiceClient {
	return e.client
}

// ClientConn 返回 gRPC 客户端连接
func (e *TestEnv) ClientConn() *grpc.ClientConn {
	return e.clientCC
}

// Server 返回指定索引的服务器
func (e *TestEnv) Server(index int) *TestServer {
	if index < 0 || index >= len(e.servers) {
		return nil
	}
	return e.servers[index]
}

// Dispatcher 返回指定索引的 Dispatcher
func (e *TestEnv) Dispatcher(index int) *dispatcher.Dispatcher {
	if s := e.Server(index); s != nil {
		return s.dispatcher
	}
	return nil
}

// GetObject 获取测试对象
func (e *TestEnv) GetObject(objectKey string) *TestObject {
	if obj, ok := e.createdObjects.Load(objectKey); ok {
		return obj.(*TestObject)
	}
	return nil
}

// WaitForObject 等待对象创建
func (e *TestEnv) WaitForObject(objectKey string, timeout time.Duration) *TestObject {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if obj := e.GetObject(objectKey); obj != nil {
			return obj
		}
		time.Sleep(10 * time.Millisecond)
	}
	return nil
}

// AddServer 动态添加服务器
func (e *TestEnv) AddServer() *TestServer {
	server := e.createServer()
	e.servers = append(e.servers, server)
	return server
}

// RemoveServer 移除指定索引的服务器
func (e *TestEnv) RemoveServer(index int) {
	if index < 0 || index >= len(e.servers) {
		return
	}
	server := e.servers[index]

	// Unregister from etcd first
	e.etcdEnv.UnregisterNode(server.node.RegisterKey())

	// Close dispatcher first: destroys objects and closes server-side streams.
	// This must happen before GracefulStop to avoid blocking on long-lived streams.
	server.dispatcher.Close()
	server.grpcServer.GracefulStop()
	_ = server.listener.Close()

	// Remove from servers list
	e.servers = append(e.servers[:index], e.servers[index+1:]...)
}

// ContextWithObjectKey 返回带有 objectKey 的 context
func (e *TestEnv) ContextWithObjectKey(objectKey string) context.Context {
	return sctx.WithNsAndObjectKey(e.ctx, e.config.Namespace, objectKey)
}

// ContextWithRouteAndObjectKey 返回带有 routeKey 和 objectKey 的 context
func (e *TestEnv) ContextWithRouteAndObjectKey(routeKey, objectKey string) context.Context {
	return sctx.WithNsRouteAndObjectKey(e.ctx, e.config.Namespace, routeKey, objectKey)
}

// SetPanicInitUntil 设置指定 objectKey 在 until 之前每次 InitObject 调用都会 panic
func (e *TestEnv) SetPanicInitUntil(objectKey string, until time.Time) {
	e.panicInitUntil.Store(objectKey, until)
}

// InitCalls 返回指定 objectKey 的 InitObject 调用次数（含失败的）
func (e *TestEnv) InitCalls(objectKey string) int64 {
	if v, ok := e.initCalls.Load(objectKey); ok {
		return v.(*atomic.Int64).Load()
	}
	return 0
}

// ArmCloseRetry 让下一次 EchoCloseRetry 返回关闭标记
func (e *TestEnv) ArmCloseRetry() { e.closeRetryArmed.Store(true) }

// TestObject 测试对象
type TestObject struct {
	ns         string
	key        string
	counter    atomic.Int64
	createTime time.Time
	destroyed  atomic.Bool
	// destroyReason 记录 Destroy 收到的原因，-1 表示尚未销毁
	destroyReason atomic.Int64
	tickCount     atomic.Int64
	lastTickMs    atomic.Int64

	// Stream 相关
	streamHandlers sync.Map // clientID -> *TestStreamHandler
	msgReceived    atomic.Int64
	msgSent        atomic.Int64

	// 串行执行验证
	mu        sync.Mutex
	execOrder []string
	executing atomic.Bool

	// Reference to server stream for sending messages
	ss core.ServerStream
}

// TestObjectInit 测试对象初始化器
type TestObjectInit struct {
	env *TestEnv
}

// InitObject 实现 core.ObjectInitI
func (i *TestObjectInit) InitObject(ns, objectKey string) (core.ObjectI, error) {
	calls, _ := i.env.initCalls.LoadOrStore(objectKey, new(atomic.Int64))
	calls.(*atomic.Int64).Add(1)
	// 检查限时 panic：在指定时间之前每次调用都 panic
	if v, ok := i.env.panicInitUntil.Load(objectKey); ok {
		if time.Now().Before(v.(time.Time)) {
			panic("intentional timed panic in InitObject for key: " + objectKey)
		}
	}
	if strings.HasPrefix(objectKey, panicInitPrefix) {
		panic("intentional panic in InitObject for key: " + objectKey)
	}
	time.Sleep(ObjectInitDelay)
	obj := &TestObject{
		ns:         ns,
		key:        objectKey,
		createTime: time.Now(),
		execOrder:  make([]string, 0),
	}
	obj.destroyReason.Store(-1)
	i.env.createdObjects.Store(objectKey, obj)
	return obj, nil
}

// Destroy 实现 core.ObjectI
func (o *TestObject) Destroy(ns, objectKey string, reason core.CloseReason) error {
	if strings.HasPrefix(objectKey, panicDestroyPrefix) {
		panic("intentional panic in Destroy for key: " + objectKey)
	}
	time.Sleep(ObjectDestroyDelay)
	o.destroyReason.Store(int64(reason))
	o.destroyed.Store(true)
	return nil
}

// Tick 实现 core.ObjectI
func (o *TestObject) Tick(tickCount int64, nowMilli int64) error {
	if strings.HasPrefix(o.key, panicTickPrefix) {
		panic("intentional panic in Tick for key: " + o.key)
	}
	o.tickCount.Store(tickCount)
	o.lastTickMs.Store(nowMilli)
	if strings.HasPrefix(o.key, closeTickPrefix) {
		return core.CloseObject(nil)
	}
	return nil
}

// OnConnect 实现 core.ObjectI
func (o *TestObject) OnConnect(ss core.ServerStream) core.ObjectStreamHandler {
	if strings.HasPrefix(o.key, panicOnConnectPrefix) {
		panic("intentional panic in OnConnect for key: " + o.key)
	}
	handler := &TestStreamHandler{
		object: o,
		ss:     ss,
	}
	o.ss = ss
	return handler
}

// GetCounter 获取计数器值
func (o *TestObject) GetCounter() int64 {
	return o.counter.Load()
}

// IncrCounter 增加计数器
func (o *TestObject) IncrCounter(delta int64) int64 {
	return o.counter.Add(delta)
}

// IncIf 条件递增：当 counter == expected 时加一，返回 (success, currentValue)
// 由于 RPC 在对象 goroutine 串行执行，这里不需要额外加锁
func (o *TestObject) IncIf(expected int64) (bool, int64) {
	cur := o.counter.Load()
	if cur == expected {
		newVal := o.counter.Add(1)
		return true, newVal
	}
	return false, cur
}

// RecordExecution 记录执行
func (o *TestObject) RecordExecution(id string, delayMs int64) {
	// Check for concurrent execution
	if !o.executing.CompareAndSwap(false, true) {
		panic("concurrent execution detected!")
	}
	defer o.executing.Store(false)

	// Delay if specified
	if delayMs > 0 {
		time.Sleep(time.Duration(delayMs) * time.Millisecond)
	}

	o.mu.Lock()
	o.execOrder = append(o.execOrder, id)
	o.mu.Unlock()
}

// GetExecutionOrder 获取执行顺序
func (o *TestObject) GetExecutionOrder() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	result := make([]string, len(o.execOrder))
	copy(result, o.execOrder)
	return result
}

// TestStreamHandler 测试 Stream 处理器
type TestStreamHandler struct {
	object       *TestObject
	ss           core.ServerStream
	disconnected atomic.Bool
	msgCount     atomic.Int64
}

// Handle 实现 core.ObjectStreamHandler
func (h *TestStreamHandler) Handle(ctx context.Context, api int32, data []byte) {
	h.msgCount.Add(1)
	h.object.msgReceived.Add(1)

	// 使用 background context 发送
	sendCtx := context.Background()

	switch api {
	case StreamAPIEcho:
		// Echo back
		if err := h.ss.Send(sendCtx, api, data); err == nil {
			h.object.msgSent.Add(1)
		}
	case StreamAPIBroadcast:
		// Echo back with broadcast marker
		if err := h.ss.Send(sendCtx, api, append([]byte("broadcast:"), data...)); err == nil {
			h.object.msgSent.Add(1)
		}
	case StreamAPIIncIf:
		// 解码 expected（8字节 big-endian int64），执行 IncIf，编码结果发回
		if len(data) == 8 {
			expected := int64(data[0])<<56 | int64(data[1])<<48 | int64(data[2])<<40 | int64(data[3])<<32 |
				int64(data[4])<<24 | int64(data[5])<<16 | int64(data[6])<<8 | int64(data[7])
			success, val := h.object.IncIf(expected)
			resp := make([]byte, 9)
			if success {
				resp[0] = 1
			}
			resp[1] = byte(val >> 56) //nolint:gosec // 有意的大端字节序列化
			resp[2] = byte(val >> 48) //nolint:gosec // 有意的大端字节序列化
			resp[3] = byte(val >> 40) //nolint:gosec // 有意的大端字节序列化
			resp[4] = byte(val >> 32) //nolint:gosec // 有意的大端字节序列化
			resp[5] = byte(val >> 24) //nolint:gosec // 有意的大端字节序列化
			resp[6] = byte(val >> 16) //nolint:gosec // 有意的大端字节序列化
			resp[7] = byte(val >> 8)  //nolint:gosec // 有意的大端字节序列化
			resp[8] = byte(val)       //nolint:gosec // 有意的大端字节序列化
			if err := h.ss.Send(sendCtx, api, resp); err == nil {
				h.object.msgSent.Add(1)
			}
		}
	case StreamAPIPanic:
		// Trigger panic for testing
		panic("intentional panic in stream handler")
	}
}

// Disconnect 实现 core.ObjectStreamHandler
func (h *TestStreamHandler) Disconnect() {
	h.disconnected.Store(true)
}

// TestServiceImpl 测试服务实现
type TestServiceImpl struct {
	testpb.UnimplementedTestServiceServer
	env *TestEnv
}

// Echo 实现 TestService.Echo
func (s *TestServiceImpl) Echo(ctx context.Context, req *testpb.EchoRequest) (*testpb.EchoResponse, error) {
	obj := sctx.GetObject(ctx)
	if obj == nil {
		return nil, fmt.Errorf("object not found in context")
	}
	testObj := obj.(*TestObject)
	resp := &testpb.EchoResponse{
		Message:   req.Message,
		ObjectKey: testObj.key,
		Namespace: testObj.ns,
	}
	switch req.Message {
	case EchoCloseOK:
		return resp, core.CloseObject(nil)
	case EchoCloseRetry:
		if s.env.closeRetryArmed.CompareAndSwap(true, false) {
			return nil, core.CloseObject(core.ErrRetry)
		}
	}
	return resp, nil
}

// GetCounter 实现 TestService.GetCounter
func (s *TestServiceImpl) GetCounter(ctx context.Context, req *testpb.GetCounterRequest) (*testpb.GetCounterResponse, error) {
	obj := sctx.GetObject(ctx)
	if obj == nil {
		return nil, fmt.Errorf("object not found in context")
	}
	testObj := obj.(*TestObject)
	return &testpb.GetCounterResponse{
		Value:     testObj.GetCounter(),
		ObjectKey: testObj.key,
	}, nil
}

// IncrCounter 实现 TestService.IncrCounter
func (s *TestServiceImpl) IncrCounter(ctx context.Context, req *testpb.IncrCounterRequest) (*testpb.IncrCounterResponse, error) {
	obj := sctx.GetObject(ctx)
	if obj == nil {
		return nil, fmt.Errorf("object not found in context")
	}
	testObj := obj.(*TestObject)
	return &testpb.IncrCounterResponse{
		Value:     testObj.IncrCounter(req.Delta),
		ObjectKey: testObj.key,
	}, nil
}

// Sleep 实现 TestService.Sleep
func (s *TestServiceImpl) Sleep(ctx context.Context, req *testpb.SleepRequest) (*testpb.SleepResponse, error) {
	obj := sctx.GetObject(ctx)
	if obj == nil {
		return nil, fmt.Errorf("object not found in context")
	}
	testObj := obj.(*TestObject)
	time.Sleep(time.Duration(req.DurationMs) * time.Millisecond)
	return &testpb.SleepResponse{
		ObjectKey: testObj.key,
	}, nil
}

// RecordExecution 实现 TestService.RecordExecution
func (s *TestServiceImpl) RecordExecution(ctx context.Context, req *testpb.RecordExecutionRequest) (*testpb.RecordExecutionResponse, error) {
	obj := sctx.GetObject(ctx)
	if obj == nil {
		return nil, fmt.Errorf("object not found in context")
	}
	testObj := obj.(*TestObject)
	testObj.RecordExecution(req.ExecutionId, req.DelayMs)
	return &testpb.RecordExecutionResponse{
		ObjectKey: testObj.key,
	}, nil
}

// GetExecutionOrder 实现 TestService.GetExecutionOrder
func (s *TestServiceImpl) GetExecutionOrder(ctx context.Context, req *testpb.GetExecutionOrderRequest) (*testpb.GetExecutionOrderResponse, error) {
	obj := sctx.GetObject(ctx)
	if obj == nil {
		return nil, fmt.Errorf("object not found in context")
	}
	testObj := obj.(*TestObject)
	return &testpb.GetExecutionOrderResponse{
		Executions: testObj.GetExecutionOrder(),
		ObjectKey:  testObj.key,
	}, nil
}

// TriggerPanic 实现 TestService.TriggerPanic
func (s *TestServiceImpl) TriggerPanic(ctx context.Context, req *testpb.TriggerPanicRequest) (*testpb.TriggerPanicResponse, error) {
	panic(req.Message)
}

// GetTickInfo 实现 TestService.GetTickInfo
func (s *TestServiceImpl) GetTickInfo(ctx context.Context, req *testpb.GetTickInfoRequest) (*testpb.GetTickInfoResponse, error) {
	obj := sctx.GetObject(ctx)
	if obj == nil {
		return nil, fmt.Errorf("object not found in context")
	}
	testObj := obj.(*TestObject)
	return &testpb.GetTickInfoResponse{
		TickCount:  testObj.tickCount.Load(),
		LastTickMs: testObj.lastTickMs.Load(),
		ObjectKey:  testObj.key,
	}, nil
}

// GetObjectInfo 实现 TestService.GetObjectInfo
func (s *TestServiceImpl) GetObjectInfo(ctx context.Context, req *testpb.GetObjectInfoRequest) (*testpb.GetObjectInfoResponse, error) {
	obj := sctx.GetObject(ctx)
	if obj == nil {
		return nil, fmt.Errorf("object not found in context")
	}
	testObj := obj.(*TestObject)
	return &testpb.GetObjectInfoResponse{
		ObjectKey:          testObj.key,
		Namespace:          testObj.ns,
		CreateTimeMs:       testObj.createTime.UnixMilli(),
		Counter:            testObj.counter.Load(),
		Destroyed:          testObj.destroyed.Load(),
		StreamHandlerCount: int64(countSyncMap(&testObj.streamHandlers)),
		MsgReceived:        testObj.msgReceived.Load(),
		MsgSent:            testObj.msgSent.Load(),
	}, nil
}

// IncIf 实现 TestService.IncIf
func (s *TestServiceImpl) IncIf(ctx context.Context, req *testpb.IncIfRequest) (*testpb.IncIfResponse, error) {
	obj := sctx.GetObject(ctx)
	if obj == nil {
		return nil, fmt.Errorf("object not found in context")
	}
	testObj := obj.(*TestObject)
	success, val := testObj.IncIf(req.Expected)
	return &testpb.IncIfResponse{
		Success:   success,
		Value:     val,
		ObjectKey: testObj.key,
	}, nil
}

// EchoGrpcCastMsg 实现 TestService.EchoGrpcCastMsg (Cast 方法)
func (s *TestServiceImpl) EchoGrpcCastMsg(ctx context.Context, req *testpb.EchoRequest) (*testpb.EchoResponse, error) {
	obj := sctx.GetObject(ctx)
	if obj == nil {
		return nil, fmt.Errorf("object not found in context")
	}
	testObj := obj.(*TestObject)
	// Cast 方法只执行，不返回
	testObj.RecordExecution("cast:"+req.Message, 0)
	return &testpb.EchoResponse{
		Message:   req.Message,
		ObjectKey: testObj.key,
	}, nil
}

// testHostEchoConnector 测试用 host stream connector，echo 回所有收到的消息
type testHostEchoConnector struct{}

func (c *testHostEchoConnector) Connect(ss core.ServerStream) (core.StreamHandler, error) {
	return &testHostStreamHandler{ss: ss}, nil
}

type testHostStreamHandler struct {
	ss core.ServerStream
}

func (h *testHostStreamHandler) Handle(_ context.Context, api int32, data []byte) {
	_ = h.ss.Send(context.Background(), api, data)
}

func (h *testHostStreamHandler) Disconnect(_ core.ServerStream) {}

// countSyncMap 统计 sync.Map 中的元素数量
func countSyncMap(m *sync.Map) int {
	count := 0
	m.Range(func(_, _ any) bool {
		count++
		return true
	})
	return count
}
