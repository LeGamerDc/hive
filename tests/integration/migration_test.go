package integration

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/legamerdc/hive/standards/streammgr"
	"github.com/legamerdc/hive/stream"
	"github.com/legamerdc/hive/tests/testpb"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
)

// migrationConfig 迁移测试专用配置
func migrationConfig(serverCount int) *TestConfig {
	cfg := DefaultTestConfig()
	cfg.ServerCount = serverCount
	cfg.EnableStream = true
	cfg.BeginDestroyTimeout = 3 * time.Second
	return cfg
}

// createMigrationObjects 批量创建对象，返回 objectKey 列表
func createMigrationObjects(t *testing.T, env *TestEnv, prefix string, count int) []string {
	t.Helper()
	keys := make([]string, count)
	for i := range count {
		keys[i] = fmt.Sprintf("%s-%d", prefix, i)
		ctx, cancel := context.WithTimeout(env.ContextWithObjectKey(keys[i]), 5*time.Second)
		_, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: "create"})
		cancel()
		require.NoError(t, err, "failed to create object %s", keys[i])
	}
	return keys
}

// incIfResult RPC 访问结果
type incIfResult struct {
	total   atomic.Int64
	success atomic.Int64
	errors  atomic.Int64
}

// startIncIfAccess 启动持续的 IncIf RPC 访问
// 维护每个对象的 expected 值；IncIf 返回 false（迁移后计数器重置）时更新 expected。
// 关键约束：每次 RPC 调用都不应报错。
func startIncIfAccess(env *TestEnv, keys []string, concurrency int) (stop func(), result *incIfResult) {
	res := &incIfResult{}
	stopCh := make(chan struct{})
	var once sync.Once
	var wg sync.WaitGroup

	// 每个 key 维护独立的 expected 计数器
	expectedMap := make(map[string]*atomic.Int64, len(keys))
	for _, k := range keys {
		e := &atomic.Int64{}
		expectedMap[k] = e
	}

	for range concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stopCh:
					return
				default:
				}
				for _, key := range keys {
					exp := expectedMap[key].Load()
					ctx, cancel := context.WithTimeout(env.ContextWithObjectKey(key), 10*time.Second)
					res.total.Add(1)
					resp, err := env.Client().IncIf(ctx, &testpb.IncIfRequest{Expected: exp})
					cancel()
					if err != nil {
						res.errors.Add(1)
					} else {
						res.success.Add(1)
						if resp.Success {
							// 递增成功，更新本地 expected
							expectedMap[key].CompareAndSwap(exp, exp+1)
						} else {
							// 迁移后 counter 重置，同步 expected
							expectedMap[key].Store(resp.Value)
						}
					}
				}
				time.Sleep(10 * time.Millisecond)
			}
		}()
	}

	return func() {
		once.Do(func() { close(stopCh) })
		wg.Wait()
	}, res
}

// echoStreamResult Stream 访问结果
type echoStreamResult struct {
	total       atomic.Int64
	sendSuccess atomic.Int64
	sendErrors  atomic.Int64
	recvFromSvr atomic.Int64 // server 实际处理并 echo 回来的消息数
	drainErrors atomic.Int64 // mgr.Stop 时队列中未投递的消息数
}

type echoClientHandler struct {
	result *echoStreamResult
}

func (h *echoClientHandler) OnRecv(_ context.Context, _ int32, _ []byte) {
	h.result.recvFromSvr.Add(1)
}

func (h *echoClientHandler) OnDisconnect() {}

// startEchoStreamAccess 启动持续的 streammgr Echo 发送
// streammgr 采用纯异步模式：Send 入队即返回，后台自动连接/重连和投递。
// 通过 SendErrorHandler 跟踪未投递的消息，与 recvFromSvr 一起做完整计数。
func startEchoStreamAccess(env *TestEnv, keys []string, concurrency int) (stop func(), result *echoStreamResult) {
	res := &echoStreamResult{}
	stopCh := make(chan struct{})
	var once sync.Once
	var wg sync.WaitGroup

	ns := env.config.Namespace
	streamClient := stream.NewClient(env.ClientConn())
	mgr := streammgr.NewManager(streamClient,
		streammgr.WithOnConnect(func(_, _ string, _ metadata.MD, _ func(context.Context, int32, []byte) error) (streammgr.ClientHandler, error) {
			return &echoClientHandler{result: res}, nil
		}),
		streammgr.WithSendErrorHandler(func(_, _ string, _ context.Context, _ int32, _ []byte, _ error) {
			res.drainErrors.Add(1)
		}),
		streammgr.WithMaxIdleTime(10*time.Minute),
		streammgr.WithReconnectBackoff(50*time.Millisecond, 300*time.Millisecond),
	)

	for range concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stopCh:
					return
				default:
				}
				for _, key := range keys {
					res.total.Add(1)
					err := mgr.Send(context.Background(), ns, key, StreamAPIEcho, []byte("ping"))
					if err != nil {
						res.sendErrors.Add(1)
					} else {
						res.sendSuccess.Add(1)
					}
				}
				time.Sleep(30 * time.Millisecond)
			}
		}()
	}

	return func() {
		once.Do(func() { close(stopCh) })
		wg.Wait()
		time.Sleep(3 * time.Second)
		mgr.Stop()
	}, res
}

// assertMigrationResult 断言迁移期间每次调用都成功
// - RPC: 依赖 NodeErrRetryUnaryInterceptor 透明重试，success 必须等于 total
// - Stream (async model):
//   - Send 入队即返回，sendErrors 仅在 ErrQueueFull 时出现
//   - recvFromSvr + drainErrors 应等于 total（完整计数：要么被 server 处理并 echo 回来，要么在 Stop 时被 drain）
//   - 允许少量偏差（迁移期间 echo 丢失不可避免）
func assertMigrationResult(t *testing.T, tag string, rpc *incIfResult, stm *echoStreamResult) {
	t.Helper()
	rpcTotal := rpc.total.Load()
	rpcSuccess := rpc.success.Load()
	stmTotal := stm.total.Load()
	stmRecv := stm.recvFromSvr.Load()
	stmDrain := stm.drainErrors.Load()

	t.Logf("[%s] RPC: total=%d success=%d errors=%d | Stream: total=%d recvFromSvr=%d drainErrors=%d sendErrors=%d",
		tag, rpcTotal, rpcSuccess, rpc.errors.Load(), stmTotal, stmRecv, stmDrain, stm.sendErrors.Load())

	require.Positive(t, rpcTotal, "[%s] 至少需要发起一次 RPC 调用", tag)
	require.Equal(t, rpcTotal, rpcSuccess,
		"[%s] 每次 RPC 调用都必须成功（NodeErrRetryUnaryInterceptor 应透明重试）", tag)

	require.Positive(t, stmTotal, "[%s] 至少需要发起一次 Stream Send", tag)
	require.Zero(t, stm.sendErrors.Load(),
		"[%s] Send 不应返回 ErrQueueFull（队列足够大）", tag)

	// 异步模式下 echo 可能因迁移期间连接断开而少量丢失（server 已处理但 echo 未到达 recv）
	// 要求至少 90% 的消息被 server 处理并 echo 回来
	accounted := stmRecv + stmDrain
	require.InDelta(t, stmTotal, accounted, float64(stmTotal)*0.1,
		"[%s] recvFromSvr(%d) + drainErrors(%d) = %d 应接近 total(%d)", tag, stmRecv, stmDrain, accounted, stmTotal)
	require.Greater(t, stmRecv, stmTotal*8/10,
		"[%s] server 处理的消息应占总量的 80%% 以上", tag)
}

// TestMigrationAddNode 验证新增节点时 RPC/Stream 请求无错误
func TestMigrationAddNode(t *testing.T) {
	env := NewTestEnv(t, migrationConfig(2))
	env.Setup()
	defer env.Cleanup()

	keys := createMigrationObjects(t, env, "add", 10)

	rpcStop, rpcRes := startIncIfAccess(env, keys, 2)
	defer rpcStop()
	stmStop1, stmRes1 := startEchoStreamAccess(env, keys, 2)
	defer stmStop1()

	// 稳定运行一段时间
	time.Sleep(500 * time.Millisecond)

	// 新增节点
	t.Log(">>> 新增节点 (2 -> 3)")
	env.AddServer()

	// 等待迁移完成（对象需要 Init 500ms，Destroy 500ms）
	time.Sleep(5 * time.Second)

	rpcStop()
	stmStop1()
	assertMigrationResult(t, "AddNode", rpcRes, stmRes1)
}

// TestMigrationRemoveNode 验证移除节点时 RPC/Stream 请求无错误
func TestMigrationRemoveNode(t *testing.T) {
	env := NewTestEnv(t, migrationConfig(3))
	env.Setup()
	defer env.Cleanup()

	keys := createMigrationObjects(t, env, "remove", 10)

	rpcStop2, rpcRes2 := startIncIfAccess(env, keys, 2)
	defer rpcStop2()
	stmStop2, stmRes2 := startEchoStreamAccess(env, keys, 2)
	defer stmStop2()

	time.Sleep(500 * time.Millisecond)

	// 移除最后一个节点
	t.Log(">>> 移除节点 (3 -> 2)")
	env.RemoveServer(len(env.servers) - 1)

	// 等待迁移完成
	time.Sleep(5 * time.Second)

	rpcStop2()
	stmStop2()
	assertMigrationResult(t, "RemoveNode", rpcRes2, stmRes2)
}

// TestMigrationRestartNode 验证重启节点时 RPC/Stream 请求无错误
func TestMigrationRestartNode(t *testing.T) {
	env := NewTestEnv(t, migrationConfig(3))
	env.Setup()
	defer env.Cleanup()

	keys := createMigrationObjects(t, env, "restart", 10)

	rpcStop3, rpcRes3 := startIncIfAccess(env, keys, 2)
	defer rpcStop3()
	stmStop3, stmRes3 := startEchoStreamAccess(env, keys, 2)
	defer stmStop3()

	time.Sleep(500 * time.Millisecond)

	// 停止一个节点
	t.Log(">>> 停止节点 1 (3 -> 2)")
	env.RemoveServer(1)
	time.Sleep(3 * time.Second)

	// 重启（新增替代节点）
	t.Log(">>> 启动替代节点 (2 -> 3)")
	env.AddServer()
	time.Sleep(5 * time.Second)

	rpcStop3()
	stmStop3()
	assertMigrationResult(t, "RestartNode", rpcRes3, stmRes3)
}
