package integration

import (
	"context"
	"testing"
	"time"

	"github.com/legamerdc/hive/tests/testpb"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestGracefulShutdownAllObjectsClosed 验证关闭时所有对象的 Destroy 都被调用
// 测试多节点场景：多个节点上均有对象，关闭后所有对象应进入 destroyed 状态
func TestGracefulShutdownAllObjectsClosed(t *testing.T) {
	cfg := DefaultTestConfig()
	cfg.ServerCount = 2
	cfg.EnableStream = true
	// BeginDestroyTimeout 需要足够大，让 Destroy 500ms 延迟可以完成
	cfg.BeginDestroyTimeout = 3 * time.Second

	env := NewTestEnv(t, cfg)
	env.Setup()
	// 不使用 defer Cleanup，手动控制关闭顺序

	const objectCount = 6
	keys := make([]string, objectCount)
	for i := range objectCount {
		keys[i] = "close-test-" + string(rune('a'+i))
		ctx, cancel := context.WithTimeout(env.ContextWithObjectKey(keys[i]), 5*time.Second)
		_, err := env.Client().Echo(ctx, &testpb.EchoRequest{Message: "create"})
		cancel()
		require.NoError(t, err, "failed to create object %s", keys[i])
	}

	// 等待所有对象都在 createdObjects 中注册
	for _, key := range keys {
		obj := env.WaitForObject(key, 3*time.Second)
		require.NotNil(t, obj, "object %s should exist", key)
		assert.False(t, obj.destroyed.Load(), "object %s should not be destroyed yet", key)
	}

	// 关闭客户端，停止发送新请求
	_ = env.clientCC.Close()
	env.clientCC = nil

	// 逐个关闭 dispatcher，触发所有对象的 Destroy
	for _, server := range env.servers {
		server.dispatcher.Close()
	}

	// 等待所有 Destroy 完成（每个对象 Destroy 耗时 500ms）
	time.Sleep(2 * time.Second)

	// 验证所有对象都已 Destroy
	for _, key := range keys {
		obj := env.GetObject(key)
		if obj != nil {
			assert.True(t, obj.destroyed.Load(), "object %s should be destroyed after shutdown", key)
		}
	}

	// 调用 Cleanup 清理剩余资源（跳过已关闭的 dispatcher）
	env.Cleanup()
}
