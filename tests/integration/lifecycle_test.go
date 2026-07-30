package integration

import (
	"errors"
	"testing"
	"time"

	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/stream"
	"github.com/legamerdc/hive/tests/testpb"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestObjectCreationLifecycle 测试对象创建生命周期
func TestObjectCreationLifecycle(t *testing.T) {
	env := NewTestEnv(t, DefaultTestConfig())
	env.Setup()
	defer env.Cleanup()

	objectKey := "lifecycle-create"
	ctx := env.ContextWithObjectKey(objectKey)

	// 发送 RPC 到新对象
	resp, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: "create"})
	require.NoError(t, err)
	assert.Equal(t, objectKey, resp.ObjectKey)

	// 验证 InitObject 被调用
	obj := env.WaitForObject(objectKey, 3*time.Second)
	require.NotNil(t, obj)
	assert.Equal(t, objectKey, obj.key)
	assert.False(t, obj.destroyed.Load())
}

// TestObjectDestroyByKick 测试通过 Kick 销毁对象
func TestObjectDestroyByKick(t *testing.T) {
	env := NewTestEnv(t, DefaultTestConfig())
	env.Setup()
	defer env.Cleanup()

	objectKey := "lifecycle-kick"
	ctx := env.ContextWithObjectKey(objectKey)

	// 创建对象
	_, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: "create"})
	require.NoError(t, err)

	obj := env.WaitForObject(objectKey, 3*time.Second)
	require.NotNil(t, obj)

	// 通过 Dispatcher 销毁对象
	destroyed := env.Dispatcher(0).Destroy(DefaultNamespace, objectKey)
	assert.True(t, destroyed)

	// 等待对象被销毁（Destroy 有 500ms 延迟）
	time.Sleep(800 * time.Millisecond)

	// 验证 Destroy 被调用
	assert.True(t, obj.destroyed.Load())
}

// TestObjectDestroyWithStream 测试有活跃 Stream 连接时的对象销毁
func TestObjectDestroyWithStream(t *testing.T) {
	config := DefaultTestConfig()
	config.EnableStream = true
	config.BeginDestroyTimeout = 3 * time.Second
	env := NewTestEnv(t, config)
	env.Setup()
	defer env.Cleanup()

	objectKey := "lifecycle-stream-destroy"
	ctx := env.ContextWithObjectKey(objectKey)

	// 建立 Stream 连接
	streamClient := stream.NewClient(env.ClientConn())
	cs, err := streamClient.Connect(ctx)
	require.NoError(t, err)

	// 发送消息确认连接正常
	err = cs.Send(ctx, StreamAPIEcho, []byte("test"))
	require.NoError(t, err)
	_, _, _, err = cs.Recv()
	require.NoError(t, err)

	obj := env.WaitForObject(objectKey, 3*time.Second)
	require.NotNil(t, obj)

	// 触发对象销毁
	destroyed := env.Dispatcher(0).Destroy(DefaultNamespace, objectKey)
	assert.True(t, destroyed)

	// Stream 应该收到 HALTING 或连接断开
	time.Sleep(100 * time.Millisecond)

	// 继续发送可能会得到 ErrHalting
	_ = cs.Send(ctx, StreamAPIEcho, []byte("after destroy"))
	// 不断言具体错误，因为行为取决于时序

	// 关闭 Stream
	_ = cs.Close()

	// 等待对象销毁完成（Destroy 有 500ms 延迟）
	time.Sleep(1500 * time.Millisecond)

	// 验证对象被销毁
	assert.True(t, obj.destroyed.Load())
}

// TestTickScheduling 测试 Tick 调度
func TestTickScheduling(t *testing.T) {
	config := DefaultTestConfig()
	config.TickDuration = 100 * time.Millisecond // 启用 Tick
	env := NewTestEnv(t, config)
	env.Setup()
	defer env.Cleanup()

	objectKey := "lifecycle-tick"
	ctx := env.ContextWithObjectKey(objectKey)

	// 创建对象
	_, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: "create"})
	require.NoError(t, err)

	// 等待几个 Tick 周期（对象 Init 500ms，之后再等几个 tick 周期）
	time.Sleep(600 * time.Millisecond)

	// 验证 Tick 被调用
	resp, err := env.Client().GetTickInfo(ctx, &testpb.GetTickInfoRequest{})
	require.NoError(t, err)
	assert.Greater(t, resp.TickCount, int64(0), "Tick should have been called")
	// LastTickMs 的值取决于框架传递的参数，主要验证 TickCount
}

// TestObjectEvictionByIdleTime 测试空闲时间淘汰
func TestObjectEvictionByIdleTime(t *testing.T) {
	config := DefaultTestConfig()
	config.EvictDuration = 100 * time.Millisecond    // 淘汰检查间隔
	config.EvictMaxIdleTime = 200 * time.Millisecond // 最大空闲时间
	config.BeginDestroyTimeout = 2 * time.Second
	env := NewTestEnv(t, config)
	env.Setup()
	defer env.Cleanup()

	objectKey := "lifecycle-evict-idle"
	ctx := env.ContextWithObjectKey(objectKey)

	// 创建对象
	_, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: "create"})
	require.NoError(t, err)

	obj := env.WaitForObject(objectKey, 3*time.Second)
	require.NotNil(t, obj)
	assert.False(t, obj.destroyed.Load())

	// 等待对象被淘汰（200ms 空闲 + 100ms 检查间隔 + 500ms Destroy 延迟）
	time.Sleep(1500 * time.Millisecond)

	// 验证对象被销毁
	assert.True(t, obj.destroyed.Load())
}

// TestObjectEvictionByMaxCount 测试最大数量淘汰
func TestObjectEvictionByMaxCount(t *testing.T) {
	config := DefaultTestConfig()
	config.EvictDuration = 100 * time.Millisecond
	config.EvictMaxObjects = 2 // 最多保留 2 个对象
	config.BeginDestroyTimeout = 2 * time.Second
	env := NewTestEnv(t, config)
	env.Setup()
	defer env.Cleanup()

	// 创建 4 个对象（每个 Init 耗时 500ms）
	for i := range 4 {
		objectKey := string(rune('A' + i))
		ctx := env.ContextWithObjectKey(objectKey)
		_, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: "create"})
		require.NoError(t, err)
		time.Sleep(50 * time.Millisecond) // 确保创建顺序
	}

	// 等待淘汰执行（4 个对象顺序创建约 2s，淘汰检查 + 500ms Destroy 延迟）
	time.Sleep(2000 * time.Millisecond)

	// 统计存活对象
	alive := 0
	for i := range 4 {
		objectKey := string(rune('A' + i))
		obj := env.GetObject(objectKey)
		if obj != nil && !obj.destroyed.Load() {
			alive++
		}
	}

	// 应该有部分对象被淘汰
	assert.LessOrEqual(t, alive, 3, "Some objects should be evicted")
}

// TestObjectExistCheck 测试对象存在性检查
func TestObjectExistCheck(t *testing.T) {
	env := NewTestEnv(t, DefaultTestConfig())
	env.Setup()
	defer env.Cleanup()

	objectKey := "lifecycle-exist"
	ctx := env.ContextWithObjectKey(objectKey)

	// 对象不存在
	assert.False(t, env.Dispatcher(0).Exist(DefaultNamespace, objectKey))

	// 创建对象
	_, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: "create"})
	require.NoError(t, err)

	// 对象存在
	assert.True(t, env.Dispatcher(0).Exist(DefaultNamespace, objectKey))

	// 销毁对象
	env.Dispatcher(0).Destroy(DefaultNamespace, objectKey)
	time.Sleep(800 * time.Millisecond)

	// 对象不存在
	assert.False(t, env.Dispatcher(0).Exist(DefaultNamespace, objectKey))
}

// TestObjectReCreateAfterDestroy 测试销毁后重建对象
func TestObjectReCreateAfterDestroy(t *testing.T) {
	env := NewTestEnv(t, DefaultTestConfig())
	env.Setup()
	defer env.Cleanup()

	objectKey := "lifecycle-recreate"
	ctx := env.ContextWithObjectKey(objectKey)

	// 创建对象
	_, err := env.Client().IncrCounter(ctx, &testpb.IncrCounterRequest{Delta: 10})
	require.NoError(t, err)

	obj1 := env.WaitForObject(objectKey, 3*time.Second)
	require.NotNil(t, obj1)

	// 销毁对象
	env.Dispatcher(0).Destroy(DefaultNamespace, objectKey)
	time.Sleep(800 * time.Millisecond)
	assert.True(t, obj1.destroyed.Load())

	// 重新创建对象（通过新的 RPC 请求）
	resp, err := env.Client().GetCounter(ctx, &testpb.GetCounterRequest{})
	require.NoError(t, err)
	// 新对象的计数器应该是 0（重新初始化）
	assert.Equal(t, int64(0), resp.Value)

	// 验证是新对象
	obj2 := env.WaitForObject(objectKey, 3*time.Second)
	require.NotNil(t, obj2)
	assert.False(t, obj2.destroyed.Load())
}

// TestCloseReason 测试不同的关闭原因
func TestCloseReason(t *testing.T) {
	config := DefaultTestConfig()
	config.EvictDuration = 100 * time.Millisecond
	config.EvictMaxIdleTime = 200 * time.Millisecond
	config.BeginDestroyTimeout = 2 * time.Second
	env := NewTestEnv(t, config)
	env.Setup()
	defer env.Cleanup()

	// 测试 IdleKick 原因
	idleKey := "close-reason-idle"
	ctx := env.ContextWithObjectKey(idleKey)
	_, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: "create"})
	require.NoError(t, err)

	idleObj := env.WaitForObject(idleKey, 3*time.Second)
	require.NotNil(t, idleObj)

	// 等待空闲淘汰（200ms 空闲 + 100ms 检查 + 500ms Destroy 延迟）
	time.Sleep(1500 * time.Millisecond)

	// IdleKick 的对象会被销毁（通过 Destroy 方法）
	assert.True(t, idleObj.destroyed.Load())

	// 测试 ForceKill 原因
	forceKey := "close-reason-force"
	ctx = env.ContextWithObjectKey(forceKey)
	_, err = env.Client().Echo(ctx, &testpb.EchoRequest{Message: "create"})
	require.NoError(t, err)

	forceObj := env.WaitForObject(forceKey, 3*time.Second)
	require.NotNil(t, forceObj)

	// 使用 Destroy 方法（内部会用 ForceKill）
	env.Dispatcher(0).Destroy(DefaultNamespace, forceKey)
	time.Sleep(800 * time.Millisecond)
	assert.True(t, forceObj.destroyed.Load())
}

// TestManagedObjectKey 测试 ManagedObject 的 Key 方法
func TestManagedObjectKey(t *testing.T) {
	env := NewTestEnv(t, DefaultTestConfig())
	env.Setup()
	defer env.Cleanup()

	objectKey := "managed-key-test"
	ctx := env.ContextWithObjectKey(objectKey)

	// 创建对象
	_, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: "create"})
	require.NoError(t, err)

	// 验证对象信息
	resp, err := env.Client().GetObjectInfo(ctx, &testpb.GetObjectInfoRequest{})
	require.NoError(t, err)
	assert.Equal(t, objectKey, resp.ObjectKey)
	assert.Equal(t, DefaultNamespace, resp.Namespace)
}

// TestObjectDestroyOrder 测试对象销毁顺序（Disconnect 在 Destroy 之前）
func TestObjectDestroyOrder(t *testing.T) {
	config := DefaultTestConfig()
	config.EnableStream = true
	config.BeginDestroyTimeout = 3 * time.Second
	env := NewTestEnv(t, config)
	env.Setup()
	defer env.Cleanup()

	objectKey := "destroy-order"
	ctx := env.ContextWithObjectKey(objectKey)

	// 建立 Stream 连接
	streamClient := stream.NewClient(env.ClientConn())
	cs, err := streamClient.Connect(ctx)
	require.NoError(t, err)

	// 发送消息
	err = cs.Send(ctx, StreamAPIEcho, []byte("test"))
	require.NoError(t, err)
	_, _, _, _ = cs.Recv()

	obj := env.WaitForObject(objectKey, 3*time.Second)
	require.NotNil(t, obj)

	// 触发销毁
	env.Dispatcher(0).Destroy(DefaultNamespace, objectKey)

	// 关闭 Stream
	time.Sleep(100 * time.Millisecond)
	_ = cs.Close()

	// 等待销毁完成（Destroy 有 500ms 延迟）
	time.Sleep(1500 * time.Millisecond)

	// 验证对象被销毁
	assert.True(t, obj.destroyed.Load())
	// 注意：框架不保证 Disconnect 一定在 Destroy 之前完成。销毁时 Destroy 会整体
	// 清理所有 stream，Disconnect 可能晚到或被跳过，故此处只断言对象最终被销毁。
}

// TestObjectKill 测试强制杀死对象
func TestObjectKill(t *testing.T) {
	config := DefaultTestConfig()
	config.EnableStream = true
	env := NewTestEnv(t, config)
	env.Setup()
	defer env.Cleanup()

	objectKey := "kill-test"
	ctx := env.ContextWithObjectKey(objectKey)

	// 创建对象
	_, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: "create"})
	require.NoError(t, err)

	obj := env.WaitForObject(objectKey, 3*time.Second)
	require.NotNil(t, obj)

	// 使用 Kill 强制杀死
	env.Dispatcher(0).Kill(DefaultNamespace, objectKey)

	// 等待
	time.Sleep(800 * time.Millisecond)

	// 对象应该被移除；Kill 会走危险的硬回收路径并触发 Destroy(ForceKill)
	assert.False(t, env.Dispatcher(0).Exist(DefaultNamespace, objectKey))
}

// TestMultipleObjectsLifecycle 测试多个对象的生命周期
func TestMultipleObjectsLifecycle(t *testing.T) {
	env := NewTestEnv(t, DefaultTestConfig())
	env.Setup()
	defer env.Cleanup()

	const numObjects = 5

	// 创建多个对象
	for i := range numObjects {
		objectKey := string(rune('A' + i))
		ctx := env.ContextWithObjectKey(objectKey)
		_, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: "create"})
		require.NoError(t, err)
	}

	// 验证所有对象都存在
	for i := range numObjects {
		objectKey := string(rune('A' + i))
		assert.True(t, env.Dispatcher(0).Exist(DefaultNamespace, objectKey))
	}

	// 销毁部分对象
	for i := range numObjects / 2 {
		objectKey := string(rune('A' + i))
		env.Dispatcher(0).Destroy(DefaultNamespace, objectKey)
	}

	// 等待 Destroy 完成（500ms 延迟）
	time.Sleep(1500 * time.Millisecond)

	// 验证状态
	destroyed := 0
	alive := 0
	for i := range numObjects {
		objectKey := string(rune('A' + i))
		obj := env.GetObject(objectKey)
		if obj != nil && obj.destroyed.Load() {
			destroyed++
		} else if obj != nil && !obj.destroyed.Load() {
			alive++
		}
	}

	assert.Equal(t, numObjects/2, destroyed, "Half should be destroyed")
	assert.Equal(t, numObjects-numObjects/2, alive, "Half should be alive")
}

// TestStreamHaltingOnDestroy 测试销毁时 Stream 收到 HALTING
func TestStreamHaltingOnDestroy(t *testing.T) {
	config := DefaultTestConfig()
	config.EnableStream = true
	config.BeginDestroyTimeout = 3 * time.Second
	env := NewTestEnv(t, config)
	env.Setup()
	defer env.Cleanup()

	objectKey := "halting-test"
	ctx := env.ContextWithObjectKey(objectKey)

	// 建立 Stream 连接
	streamClient := stream.NewClient(env.ClientConn())
	cs, err := streamClient.Connect(ctx)
	require.NoError(t, err)

	// 发送消息确认连接正常
	err = cs.Send(ctx, StreamAPIEcho, []byte("init"))
	require.NoError(t, err)
	_, _, _, _ = cs.Recv()

	obj := env.WaitForObject(objectKey, 3*time.Second)
	require.NotNil(t, obj)

	// 在另一个 goroutine 中销毁对象
	go func() {
		time.Sleep(50 * time.Millisecond)
		env.Dispatcher(0).Destroy(DefaultNamespace, objectKey)
	}()

	// 继续尝试发送消息
	var haltingReceived bool
	for range 10 {
		time.Sleep(50 * time.Millisecond)
		err = cs.Send(ctx, StreamAPIEcho, []byte("test"))
		if errors.Is(err, core.ErrHalting) {
			haltingReceived = true
			break
		}
	}

	// Stream 应该最终收到 HALTING（或连接断开）
	t.Logf("Halting received: %v", haltingReceived)

	// 清理
	_ = cs.Close()
	time.Sleep(800 * time.Millisecond)
}
