package integration

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/tests/testpb"

	"github.com/stretchr/testify/require"
)

// 本文件的用例依赖 standards/worker3 才有的行为（主动关闭、Init 退避、Kill 接手卡住的回调）。
// 以 standards/worker 运行时跳过：它不消费关闭请求，Kill 也不等 Destroy 返回。
func requireWorker3(t *testing.T) {
	t.Helper()
	if !usingWorker3() {
		t.Skipf("requires %s=worker3", WorkerImplEnv)
	}
}

// TestCloseObjectFromRPC：handler 返回 core.CloseObject(nil) 时，调用方收到成功响应，
// 对象随后以 Requested 关闭；下一次请求打到重建的新实例。
func TestCloseObjectFromRPC(t *testing.T) {
	requireWorker3(t)
	env := NewTestEnv(t, DefaultTestConfig())
	env.Setup()
	defer env.Cleanup()

	objectKey := "close-object-rpc"
	ctx := env.ContextWithObjectKey(objectKey)

	resp, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: EchoCloseOK})
	require.NoError(t, err, "the close marker must be decoded into a successful response")
	require.Equal(t, EchoCloseOK, resp.Message)

	first := env.GetObject(objectKey)
	require.NotNil(t, first)
	require.Eventually(t, first.destroyed.Load, 5*time.Second, 20*time.Millisecond)
	require.EqualValues(t, core.Requested, first.destroyReason.Load())

	_, err = env.Client().Echo(ctx, &testpb.EchoRequest{Message: "after-close"})
	require.NoError(t, err)
	require.NotSame(t, first, env.GetObject(objectKey), "the next request must reach a new instance")
}

// TestCloseObjectWithRetryReachesNewInstance：handler 返回 core.CloseObject(core.ErrRetry) 时，
// 客户端的重试落在旧实例 Destroy 之后重建的新实例上。
func TestCloseObjectWithRetryReachesNewInstance(t *testing.T) {
	requireWorker3(t)
	env := NewTestEnv(t, DefaultTestConfig())
	env.Setup()
	defer env.Cleanup()

	objectKey := "close-object-retry"
	ctx := env.ContextWithObjectKey(objectKey)

	_, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: "create"})
	require.NoError(t, err)
	first := env.GetObject(objectKey)
	require.NotNil(t, first)

	env.ArmCloseRetry()
	resp, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: EchoCloseRetry})
	require.NoError(t, err, "the retry must succeed on the rebuilt instance")
	require.Equal(t, EchoCloseRetry, resp.Message)

	// 新实例只能在旧实例 Destroy 返回之后创建。
	require.True(t, first.destroyed.Load())
	require.EqualValues(t, core.Requested, first.destroyReason.Load())
	require.NotSame(t, first, env.GetObject(objectKey))
}

// TestCloseObjectFromTick：Tick 返回 core.CloseObject(nil) 时对象以 Requested 关闭。
func TestCloseObjectFromTick(t *testing.T) {
	requireWorker3(t)
	config := DefaultTestConfig()
	config.TickDuration = 100 * time.Millisecond
	env := NewTestEnv(t, config)
	env.Setup()
	defer env.Cleanup()

	objectKey := closeTickPrefix + "1"
	ctx := env.ContextWithObjectKey(objectKey)

	_, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: "create"})
	require.NoError(t, err)
	obj := env.GetObject(objectKey)
	require.NotNil(t, obj)

	require.Eventually(t, obj.destroyed.Load, 10*time.Second, 20*time.Millisecond)
	require.EqualValues(t, core.Requested, obj.destroyReason.Load())
	require.Eventually(t, func() bool { return !env.Dispatcher(0).Exist(DefaultNamespace, objectKey) },
		5*time.Second, 20*time.Millisecond)
}

// TestInitBackoff：配置退避策略后，退避期内的请求不再触达 InitObject；到期后重新 Init，
// 策略看到递增的连续失败次数；Init 成功后计数归零。
func TestInitBackoff(t *testing.T) {
	requireWorker3(t)
	const base = 800 * time.Millisecond
	var (
		mu   sync.Mutex
		seen []int
	)
	config := DefaultTestConfig()
	config.InitBackoff = func(_ core.ObjectKey, failures int, _ error) time.Duration {
		mu.Lock()
		seen = append(seen, failures)
		mu.Unlock()
		return time.Duration(failures) * base
	}
	failuresSeen := func() []int {
		mu.Lock()
		defer mu.Unlock()
		return append([]int(nil), seen...)
	}
	env := NewTestEnv(t, config)
	env.Setup()
	defer env.Cleanup()

	objectKey := "init-backoff"
	ctx := env.ContextWithObjectKey(objectKey)
	echo := func() error {
		_, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: "ping"})
		return err
	}

	env.SetPanicInitUntil(objectKey, time.Now().Add(time.Hour))
	require.Error(t, echo())
	failedAt := time.Now()
	require.EqualValues(t, 1, env.InitCalls(objectKey))

	// 退避期内：请求直接拿到记录的错误，InitObject 不再被调用。
	for range 5 {
		require.Error(t, echo())
	}
	require.Less(t, time.Since(failedAt), base, "the probes must have run inside the first backoff")
	require.EqualValues(t, 1, env.InitCalls(objectKey))
	require.Equal(t, []int{1}, failuresSeen())

	// 到期后的下一个请求重新 Init；连续第二次失败。
	time.Sleep(time.Until(failedAt.Add(base + 100*time.Millisecond)))
	require.Error(t, echo())
	require.EqualValues(t, 2, env.InitCalls(objectKey))
	require.Equal(t, []int{1, 2}, failuresSeen())

	// 后端恢复：第二次退避（2 * base）到期后 Init 成功。
	env.SetPanicInitUntil(objectKey, time.Now().Add(-time.Second))
	require.Eventually(t, func() bool { return echo() == nil }, 10*time.Second, 100*time.Millisecond)
	require.EqualValues(t, 3, env.InitCalls(objectKey))

	// 成功之后计数归零：销毁对象并再次失败，策略看到的是 1。
	require.True(t, env.Dispatcher(0).Destroy(DefaultNamespace, objectKey))
	require.Eventually(t, func() bool { return !env.Dispatcher(0).Exist(DefaultNamespace, objectKey) },
		5*time.Second, 20*time.Millisecond)
	env.SetPanicInitUntil(objectKey, time.Now().Add(time.Hour))
	require.Error(t, echo())
	require.Equal(t, []int{1, 2, 1}, failuresSeen())
}

// TestKillStuckObjectRecovers：对象卡在业务回调里时，Kill 不等回调返回就完成销毁，
// 之后的请求立即打到新实例。
func TestKillStuckObjectRecovers(t *testing.T) {
	requireWorker3(t)
	env := NewTestEnv(t, DefaultTestConfig())
	env.Setup()
	defer env.Cleanup()

	objectKey := "kill-stuck"
	ctx := env.ContextWithObjectKey(objectKey)

	_, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: "create"})
	require.NoError(t, err)
	first := env.GetObject(objectKey)
	require.NotNil(t, first)

	// handler 在 worker 上睡 8s；调用方 1s 后超时离开，worker 仍被占着。
	const stuck = 8 * time.Second
	callCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	stuckSince := time.Now()
	_, err = env.Client().Sleep(callCtx, &testpb.SleepRequest{DurationMs: stuck.Milliseconds()})
	require.Error(t, err)

	env.Dispatcher(0).Kill(DefaultNamespace, objectKey)
	// Kill 返回时已经 Destroy(ForceKill) 并摘除，没有等卡住的回调。
	require.False(t, env.Dispatcher(0).Exist(DefaultNamespace, objectKey))
	require.True(t, first.destroyed.Load())
	require.EqualValues(t, core.ForceKill, first.destroyReason.Load())

	_, err = env.Client().Echo(ctx, &testpb.EchoRequest{Message: "after-kill"})
	require.NoError(t, err)
	require.NotSame(t, first, env.GetObject(objectKey))
	require.Less(t, time.Since(stuckSince), stuck, "recovery must not wait for the stuck callback")
}
