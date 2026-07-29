package integration

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/legamerdc/hive/standards/streammgr"
	"github.com/legamerdc/hive/stream"
	"github.com/legamerdc/hive/tests/testpb"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
)

// TestPanicInRPC 验证 RPC handler panic 后同一对象可继续正常服务
func TestPanicInRPC(t *testing.T) {
	env := NewTestEnv(t, DefaultTestConfig())
	env.Setup()
	defer env.Cleanup()

	objectKey := "panic-rpc-obj"
	ctx := env.ContextWithObjectKey(objectKey)

	// 先创建对象
	_, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: "init"})
	require.NoError(t, err)

	// 触发 RPC panic（框架应 recover 并返回 Internal 错误）
	_, err = env.Client().TriggerPanic(ctx, &testpb.TriggerPanicRequest{Message: "boom"})
	assert.Error(t, err, "TriggerPanic should return an error")

	// 对象应仍然可以正常服务后续请求
	resp, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: "after panic"})
	require.NoError(t, err, "RPC after panic should succeed")
	assert.Equal(t, objectKey, resp.ObjectKey)
}

// TestPanicInStreamHandler 验证 StreamHandler.Handle panic 后同一对象仍可处理后续 Stream 消息
func TestPanicInStreamHandler(t *testing.T) {
	cfg := DefaultTestConfig()
	cfg.EnableStream = true
	env := NewTestEnv(t, cfg)
	env.Setup()
	defer env.Cleanup()

	objectKey := "panic-stream-obj"
	ctx := env.ContextWithObjectKey(objectKey)

	streamClient := stream.NewClient(env.ClientConn())
	cs, err := streamClient.Connect(ctx)
	require.NoError(t, err)
	defer cs.Close()

	// 先确认正常 Echo 可用
	err = cs.Send(ctx, StreamAPIEcho, []byte("before"))
	require.NoError(t, err)
	_, _, data, err := cs.Recv()
	require.NoError(t, err)
	assert.Equal(t, []byte("before"), data)

	// 发送 Panic 消息（框架应 recover，stream 连接可能断开，但对象不应崩溃）
	_ = cs.Send(ctx, StreamAPIPanic, []byte("panic now"))
	// 不断言 err，因为 panic 可能导致连接断开

	// 重新连接并验证对象可继续服务
	time.Sleep(200 * time.Millisecond)
	_ = cs.Close()

	cs2, err := streamClient.Connect(ctx)
	require.NoError(t, err, "should be able to reconnect after stream panic")
	defer cs2.Close()

	err = cs2.Send(ctx, StreamAPIEcho, []byte("after panic"))
	require.NoError(t, err, "echo after stream panic should succeed")
	_, _, data2, err := cs2.Recv()
	require.NoError(t, err)
	assert.Equal(t, []byte("after panic"), data2)
}

// TestPanicInInit 验证 InitObject panic 不影响其他对象的创建
func TestPanicInInit(t *testing.T) {
	env := NewTestEnv(t, DefaultTestConfig())
	env.Setup()
	defer env.Cleanup()

	// 访问一个会 panic 的 key（Init 会 panic，RPC 应返回错误）
	panicKey := panicInitPrefix + "test"
	panicCtx := env.ContextWithObjectKey(panicKey)
	_, err := env.Client().Echo(panicCtx, &testpb.EchoRequest{Message: "should fail"})
	assert.Error(t, err, "init panic should cause RPC to fail")

	// 正常对象仍然可以创建和访问
	normalKey := "normal-after-init-panic"
	ctx, cancel := context.WithTimeout(env.ContextWithObjectKey(normalKey), 5*time.Second)
	defer cancel()
	resp, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: "normal"})
	require.NoError(t, err, "normal object should be creatable after init panic")
	assert.Equal(t, normalKey, resp.ObjectKey)
}

// TestPanicInDestroy 验证 Destroy panic 后系统可继续正常工作
func TestPanicInDestroy(t *testing.T) {
	cfg := DefaultTestConfig()
	// BeginDestroyTimeout 需足够大（panic-destroy- 对象会在 Destroy 中 panic，
	// 框架需要有足够时间处理）
	cfg.BeginDestroyTimeout = 3 * time.Second
	env := NewTestEnv(t, cfg)
	env.Setup()
	defer env.Cleanup()

	// 创建一个 Destroy 会 panic 的对象
	panicKey := panicDestroyPrefix + "test"
	panicCtx := env.ContextWithObjectKey(panicKey)
	_, err := env.Client().Echo(panicCtx, &testpb.EchoRequest{Message: "create"})
	require.NoError(t, err)

	obj := env.WaitForObject(panicKey, 3*time.Second)
	require.NotNil(t, obj)

	// 触发销毁（Destroy 会 panic，框架应 recover）
	env.Dispatcher(0).Destroy(DefaultNamespace, panicKey)

	// 等待足够长的时间让 panic recover 逻辑运行
	time.Sleep(1000 * time.Millisecond)

	// 正常对象仍然可以创建和访问
	normalKey := "normal-after-destroy-panic"
	ctx, cancel := context.WithTimeout(env.ContextWithObjectKey(normalKey), 5*time.Second)
	defer cancel()
	resp, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: "normal"})
	require.NoError(t, err, "normal object should work after destroy panic")
	assert.Equal(t, normalKey, resp.ObjectKey)
}

// TestPanicInTick 验证 Tick panic 不影响对象的正常 RPC 服务
func TestPanicInTick(t *testing.T) {
	cfg := DefaultTestConfig()
	cfg.TickDuration = 100 * time.Millisecond
	env := NewTestEnv(t, cfg)
	env.Setup()
	defer env.Cleanup()

	// 创建一个 Tick 会 panic 的对象
	panicKey := panicTickPrefix + "test"
	panicCtx := env.ContextWithObjectKey(panicKey)
	_, err := env.Client().Echo(panicCtx, &testpb.EchoRequest{Message: "create"})
	require.NoError(t, err)

	// 等待几个 Tick 周期触发 panic
	time.Sleep(500 * time.Millisecond)

	// 对象应仍然可以服务 RPC（Tick panic 被 recover，不影响 RPC 通道）
	resp, err := env.Client().Echo(panicCtx, &testpb.EchoRequest{Message: "after tick panic"})
	require.NoError(t, err, "RPC should work even after Tick panic")
	assert.Equal(t, panicKey, resp.ObjectKey)
}

// TestPanicInInitWithStreamMgrReconnect 验证 InitObject 持续 panic 30s 期间，
// streammgr 的重连策略能正常工作：消息在 object 恢复后被成功投递。
// 目标：观察 streammgr 的指数退避重连策略是否能在 object 恢复后及时重连并投递消息。
func TestPanicInInitWithStreamMgrReconnect(t *testing.T) {
	cfg := DefaultTestConfig()
	cfg.EnableStream = true
	env := NewTestEnv(t, cfg)
	env.Setup()
	defer env.Cleanup()

	objectKey := "timed-panic-init-streammgr"
	panicDuration := 30 * time.Second

	// 设置 object 在 30s 内每次 InitObject 调用都 panic（框架会 recover）
	env.SetPanicInitUntil(objectKey, time.Now().Add(panicDuration))

	// 创建 streammgr，使用 stream.Client 作为 Connector
	streamClient := stream.NewClient(env.ClientConn())

	received := make(chan []byte, 1)
	var connectCount atomic.Int64

	mgr := streammgr.NewManager(streamClient,
		streammgr.WithOnConnect(func(ns, objectKey string, header metadata.MD, send func(ctx context.Context, api int32, data []byte) error) (streammgr.ClientHandler, error) {
			connectCount.Add(1)
			t.Logf("streammgr connected to %s/%s (connect #%d)", ns, objectKey, connectCount.Load())
			return &echoRecvHandler{received: received}, nil
		}),
		streammgr.WithReconnectBackoff(500*time.Millisecond, 3*time.Second),
		streammgr.WithConnectErrorHandler(func(ns, objectKey string, err error) {
			t.Logf("streammgr connect error for %s/%s: %v", ns, objectKey, err)
		}),
	)
	defer mgr.Stop()

	// 发送一条 Echo 消息 —— 消息入队成功，但连接会持续失败直到 30s 后 InitObject 不再 panic
	startTime := time.Now()
	msg := []byte("hello after panic recovery")
	err := mgr.Send(context.Background(), DefaultNamespace, objectKey, StreamAPIEcho, msg)
	require.NoError(t, err, "Send should enqueue the message successfully")

	// 等待 Echo 回复（预期在 ~30s 后收到）
	select {
	case data := <-received:
		elapsed := time.Since(startTime)
		t.Logf("message received after %v, total connect attempts before success: %d", elapsed, connectCount.Load())
		assert.Equal(t, msg, data, "echoed message content should match")
		assert.GreaterOrEqual(t, elapsed, panicDuration,
			"message should not arrive before the panic period ends")
	case <-time.After(90 * time.Second):
		t.Fatalf("timed out (90s) waiting for message delivery; connect attempts so far: %d", connectCount.Load())
	}

	// 验证 object 最终被成功创建并收到了消息
	obj := env.WaitForObject(objectKey, 5*time.Second)
	require.NotNil(t, obj, "object should have been created after panic period ended")
	assert.GreaterOrEqual(t, obj.msgReceived.Load(), int64(1),
		"object should have received at least 1 stream message")
}

// echoRecvHandler 实现 streammgr.ClientHandler，用于接收 Echo 回复
type echoRecvHandler struct {
	received chan<- []byte
}

func (h *echoRecvHandler) OnRecv(_ context.Context, _ int32, data []byte) {
	select {
	case h.received <- data:
	default:
	}
}

func (h *echoRecvHandler) OnDisconnect() {}

// TestPanicInOnConnect 验证 OnConnect panic 不影响对象的正常 RPC 服务
func TestPanicInOnConnect(t *testing.T) {
	cfg := DefaultTestConfig()
	cfg.EnableStream = true
	env := NewTestEnv(t, cfg)
	env.Setup()
	defer env.Cleanup()

	// 创建一个 OnConnect 会 panic 的对象（先通过 RPC 创建）
	panicKey := panicOnConnectPrefix + "test"
	panicCtx := env.ContextWithObjectKey(panicKey)
	_, err := env.Client().Echo(panicCtx, &testpb.EchoRequest{Message: "create"})
	require.NoError(t, err)

	// 尝试建立 Stream 连接（OnConnect 会 panic，连接应报错）
	streamClient := stream.NewClient(env.ClientConn())
	cs, connErr := streamClient.Connect(panicCtx)
	if connErr == nil {
		// 如果连接建立，发送消息可能触发 panic
		_ = cs.Close()
	}
	// 不断言 connErr，因为 panic 行为取决于框架实现

	// 对象应仍然可以服务 RPC
	resp, err := env.Client().Echo(panicCtx, &testpb.EchoRequest{Message: "after onconnect panic"})
	require.NoError(t, err, "RPC should work even after OnConnect panic")
	assert.Equal(t, panicKey, resp.ObjectKey)
}
