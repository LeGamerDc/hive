package naming

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

const (
	testEtcdEndpoint = "127.0.0.1:2379"
	testPrefix       = "/naming-test/"
)

func newTestClient(t *testing.T) *clientv3.Client {
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{testEtcdEndpoint},
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Skipf("Failed to connect to etcd at %s: %v", testEtcdEndpoint, err)
	}

	// 测试连接
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	_, err = cli.Get(ctx, "/")
	if err != nil {
		_ = cli.Close()
		t.Skipf("Failed to connect to etcd at %s: %v", testEtcdEndpoint, err)
	}

	return cli
}

func cleanupTestKeys(t *testing.T, cli *clientv3.Client, prefix string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := cli.Delete(ctx, prefix, clientv3.WithPrefix())
	if err != nil {
		t.Logf("Warning: failed to cleanup test keys: %v", err)
	}
}

func testUnmarshaller(k, v string) *SimpleEntry {
	return &SimpleEntry{Key: k, Value: v}
}

// testUnmarshallerWithNil 模拟解析失败返回 nil 的 unmarshaller
// 当 value 为 "invalid" 时返回 nil
func testUnmarshallerWithNil(k, v string) *SimpleEntry {
	if v == "invalid" {
		return nil
	}
	return &SimpleEntry{Key: k, Value: v}
}

func newUnavailableEtcdClient(t *testing.T) *clientv3.Client {
	t.Helper()

	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{"127.0.0.1:1"},
		DialTimeout: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Failed to create unavailable etcd client: %v", err)
	}
	t.Cleanup(func() { _ = cli.Close() })
	return cli
}

func TestDiscovery_GetInitialEntries_RespectsContextDeadline(t *testing.T) {
	cli := newUnavailableEtcdClient(t)
	discovery := NewEtcdDiscovery[*SimpleEntry](cli, testPrefix+"get-timeout/", testUnmarshaller)
	etcdDiscovery := discovery.(*EtcdDiscovery[*SimpleEntry])

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	startedAt := time.Now()
	_, _, err := etcdDiscovery.getInitialEntries(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Expected context deadline exceeded, got %v", err)
	}
	if elapsed := time.Since(startedAt); elapsed > time.Second {
		t.Fatalf("Get did not stop promptly after context deadline: %v", elapsed)
	}
}

func TestDiscovery_Watch_Basic(t *testing.T) {
	cli := newTestClient(t)
	defer cli.Close()

	prefix := testPrefix + "watch-basic/"
	cleanupTestKeys(t, cli, prefix)
	defer cleanupTestKeys(t, cli, prefix)

	// 预先写入一些数据
	ctx := context.Background()
	_, err := cli.Put(ctx, prefix+"service1", "value1")
	if err != nil {
		t.Fatalf("Failed to put initial data: %v", err)
	}

	// 创建 Discovery
	discovery := NewEtcdDiscovery(cli, prefix, testUnmarshaller)

	// 开始 Watch
	entries, updateCh, err := discovery.Watch(ctx)
	if err != nil {
		t.Fatalf("Watch failed: %v", err)
	}

	// 验证初始数据
	if len(entries) != 1 {
		t.Errorf("Expected 1 initial entry, got %d", len(entries))
	}
	if len(entries) > 0 && entries[0].RegisterKey() != prefix+"service1" {
		t.Errorf("Expected key %s, got %s", prefix+"service1", entries[0].RegisterKey())
	}

	// 写入新数据
	_, err = cli.Put(ctx, prefix+"service2", "value2")
	if err != nil {
		t.Fatalf("Failed to put new data: %v", err)
	}

	// 等待更新 - 现在返回全量 Entry 列表
	select {
	case allEntries := <-updateCh:
		// 应该有 2 个 entry（service1 和 service2）
		if len(allEntries) != 2 {
			t.Errorf("Expected 2 entries after PUT, got %d", len(allEntries))
		}
		// 验证 service2 存在
		found := false
		for _, e := range allEntries {
			if e.RegisterKey() == prefix+"service2" && e.RegisterValue() == "value2" {
				found = true
				break
			}
		}
		if !found {
			t.Error("Expected to find service2 in entries")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Timeout waiting for update")
	}

	// 删除数据
	_, err = cli.Delete(ctx, prefix+"service2")
	if err != nil {
		t.Fatalf("Failed to delete data: %v", err)
	}

	// 等待删除更新 - 现在返回全量 Entry 列表
	select {
	case allEntries := <-updateCh:
		// 应该只剩 1 个 entry（service1）
		if len(allEntries) != 1 {
			t.Errorf("Expected 1 entry after DELETE, got %d", len(allEntries))
		}
		if len(allEntries) > 0 && allEntries[0].RegisterKey() != prefix+"service1" {
			t.Errorf("Expected key %s, got %s", prefix+"service1", allEntries[0].RegisterKey())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Timeout waiting for delete update")
	}

	discovery.Stop()
}

func TestDiscovery_Watch_AlreadyWatching(t *testing.T) {
	cli := newTestClient(t)
	defer cli.Close()

	prefix := testPrefix + "already-watching/"
	cleanupTestKeys(t, cli, prefix)
	defer cleanupTestKeys(t, cli, prefix)

	discovery := NewEtcdDiscovery[*SimpleEntry](cli, prefix, testUnmarshaller)

	ctx := context.Background()

	// 第一次 Watch
	_, _, err := discovery.Watch(ctx)
	if err != nil {
		t.Fatalf("First Watch failed: %v", err)
	}

	// 第二次 Watch 应该失败
	_, _, err = discovery.Watch(ctx)
	if !errors.Is(err, ErrAlreadyWatching) {
		t.Errorf("Expected ErrAlreadyWatching, got %v", err)
	}

	discovery.Stop()
}

func TestDiscovery_Copy(t *testing.T) {
	cli := newTestClient(t)
	defer cli.Close()

	prefix := testPrefix + "copy/"
	cleanupTestKeys(t, cli, prefix)
	defer cleanupTestKeys(t, cli, prefix)

	discovery := NewEtcdDiscovery[*SimpleEntry](cli, prefix, testUnmarshaller)

	ctx := context.Background()

	// 第一个实例开始 Watch
	_, _, err := discovery.Watch(ctx)
	if err != nil {
		t.Fatalf("First Watch failed: %v", err)
	}

	// Copy 创建新实例
	discovery2 := discovery.Copy()

	// 新实例应该可以 Watch
	_, _, err = discovery2.Watch(ctx)
	if err != nil {
		t.Fatalf("Second Watch failed: %v", err)
	}

	discovery.Stop()
	discovery2.Stop()
}

func TestDiscovery_Watch_ContextCancel(t *testing.T) {
	cli := newTestClient(t)
	defer cli.Close()

	prefix := testPrefix + "ctx-cancel/"
	cleanupTestKeys(t, cli, prefix)
	defer cleanupTestKeys(t, cli, prefix)

	discovery := NewEtcdDiscovery[*SimpleEntry](cli, prefix, testUnmarshaller)

	ctx, cancel := context.WithCancel(context.Background())

	_, updateCh, err := discovery.Watch(ctx)
	if err != nil {
		t.Fatalf("Watch failed: %v", err)
	}

	// 取消 context
	cancel()

	// 等待 channel 关闭
	select {
	case _, ok := <-updateCh:
		if ok {
			// 可能还有一些更新，继续等待关闭
			for range updateCh {
			}
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Timeout waiting for channel close")
	}
}

func TestDiscovery_Stop(t *testing.T) {
	cli := newTestClient(t)
	defer cli.Close()

	prefix := testPrefix + "stop/"
	cleanupTestKeys(t, cli, prefix)
	defer cleanupTestKeys(t, cli, prefix)

	discovery := NewEtcdDiscovery[*SimpleEntry](cli, prefix, testUnmarshaller)

	ctx := context.Background()

	_, updateCh, err := discovery.Watch(ctx)
	if err != nil {
		t.Fatalf("Watch failed: %v", err)
	}

	// 主动停止
	discovery.Stop()

	// 等待 channel 关闭
	select {
	case _, ok := <-updateCh:
		if ok {
			for range updateCh {
			}
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Timeout waiting for channel close")
	}
}

func TestDiscovery_Watch_Retry(t *testing.T) {
	cli := newTestClient(t)
	defer cli.Close()

	prefix := testPrefix + "retry/"
	cleanupTestKeys(t, cli, prefix)
	defer cleanupTestKeys(t, cli, prefix)

	discovery := NewEtcdDiscovery(cli, prefix, testUnmarshaller,
		WithDiscoveryRetry(DiscoveryRetryPolicy{
			Backoff: func(attempt int) time.Duration {
				return 100 * time.Millisecond
			},
			MaxAttempts: 3,
		}),
	)

	ctx := context.Background()

	_, _, err := discovery.Watch(ctx)
	if err != nil {
		t.Fatalf("Watch failed: %v", err)
	}

	// 这个测试主要验证配置正确，实际重试需要模拟 etcd 断开
	discovery.Stop()
}

func TestDiscovery_MultipleUpdates(t *testing.T) {
	cli := newTestClient(t)
	defer cli.Close()

	prefix := testPrefix + "multi-updates/"
	cleanupTestKeys(t, cli, prefix)
	defer cleanupTestKeys(t, cli, prefix)

	discovery := NewEtcdDiscovery[*SimpleEntry](cli, prefix, testUnmarshaller)

	ctx := context.Background()

	_, updateCh, err := discovery.Watch(ctx)
	if err != nil {
		t.Fatalf("Watch failed: %v", err)
	}

	// 写入多个数据
	for i := 0; i < 5; i++ {
		key := fmt.Sprintf("%sservice%d", prefix, i)
		_, err := cli.Put(ctx, key, fmt.Sprintf("value%d", i))
		if err != nil {
			t.Fatalf("Failed to put data: %v", err)
		}
	}

	// 等待所有 5 个 entry 都出现在全量更新中
	timeout := time.After(10 * time.Second)
	var lastEntries []*SimpleEntry

loop:
	for {
		select {
		case entries, ok := <-updateCh:
			if !ok {
				break loop
			}
			lastEntries = entries
			// 全量更新模式：检查是否已有 5 个 entry
			if len(entries) >= 5 {
				break loop
			}
		case <-timeout:
			t.Fatalf("Timeout: expected 5 entries, got %d", len(lastEntries))
		}
	}

	if len(lastEntries) < 5 {
		t.Errorf("Expected at least 5 entries, got %d", len(lastEntries))
	}

	discovery.Stop()
}

// TestDiscovery_UnmarshallerReturnsNil 测试 unmarshaller 返回 nil 时的处理
func TestDiscovery_UnmarshallerReturnsNil(t *testing.T) {
	cli := newTestClient(t)
	defer cli.Close()

	prefix := testPrefix + "unmarshaller-nil/"
	cleanupTestKeys(t, cli, prefix)
	defer cleanupTestKeys(t, cli, prefix)

	ctx := context.Background()

	// 预先写入一个有效数据和一个无效数据
	_, err := cli.Put(ctx, prefix+"valid", "value1")
	if err != nil {
		t.Fatalf("Failed to put valid data: %v", err)
	}
	_, err = cli.Put(ctx, prefix+"invalid-entry", "invalid") // unmarshaller 会返回 nil
	if err != nil {
		t.Fatalf("Failed to put invalid data: %v", err)
	}

	// 使用会返回 nil 的 unmarshaller
	discovery := NewEtcdDiscovery[*SimpleEntry](cli, prefix, testUnmarshallerWithNil)

	entries, updateCh, err := discovery.Watch(ctx)
	if err != nil {
		t.Fatalf("Watch failed: %v", err)
	}

	// 初始数据应该只有 1 个（invalid 被过滤）
	if len(entries) != 1 {
		t.Errorf("Expected 1 initial entry (invalid filtered), got %d", len(entries))
	}

	// 写入一个新的有效数据
	_, err = cli.Put(ctx, prefix+"valid2", "value2")
	if err != nil {
		t.Fatalf("Failed to put valid2 data: %v", err)
	}

	// 等待更新
	select {
	case allEntries := <-updateCh:
		// 应该有 2 个有效 entry
		if len(allEntries) != 2 {
			t.Errorf("Expected 2 entries, got %d", len(allEntries))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Timeout waiting for update")
	}

	// 写入一个 invalid 数据，应该被忽略
	_, err = cli.Put(ctx, prefix+"invalid2", "invalid")
	if err != nil {
		t.Fatalf("Failed to put invalid2 data: %v", err)
	}

	// 写入另一个有效数据触发更新
	_, err = cli.Put(ctx, prefix+"valid3", "value3")
	if err != nil {
		t.Fatalf("Failed to put valid3 data: %v", err)
	}

	// 等待更新
	select {
	case allEntries := <-updateCh:
		// 应该有 3 个有效 entry（invalid2 被忽略）
		if len(allEntries) != 3 {
			t.Errorf("Expected 3 entries (invalid2 filtered), got %d", len(allEntries))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Timeout waiting for update")
	}

	discovery.Stop()
}

// TestDiscovery_StopBeforeWatch 测试在 Watch 之前调用 Stop 不会 panic
func TestDiscovery_StopBeforeWatch(t *testing.T) {
	cli := newTestClient(t)
	defer cli.Close()

	prefix := testPrefix + "stop-before-watch/"

	discovery := NewEtcdDiscovery[*SimpleEntry](cli, prefix, testUnmarshaller)

	// 在 Watch 之前调用 Stop 不应该 panic
	discovery.Stop()

	// 之后仍然可以正常 Watch
	ctx := context.Background()
	_, updateCh, err := discovery.Watch(ctx)
	if err != nil {
		t.Fatalf("Watch after Stop failed: %v", err)
	}

	discovery.Stop()

	// 等待 channel 关闭
	select {
	case _, ok := <-updateCh:
		if ok {
			for range updateCh {
			}
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Timeout waiting for channel close")
	}
}

// TestDiscovery_ErrAfterClose 测试关闭后获取 Err
func TestDiscovery_ErrAfterClose(t *testing.T) {
	cli := newTestClient(t)
	defer cli.Close()

	prefix := testPrefix + "err-after-close/"
	cleanupTestKeys(t, cli, prefix)
	defer cleanupTestKeys(t, cli, prefix)

	discovery := NewEtcdDiscovery[*SimpleEntry](cli, prefix, testUnmarshaller)

	ctx := context.Background()
	_, updateCh, err := discovery.Watch(ctx)
	if err != nil {
		t.Fatalf("Watch failed: %v", err)
	}

	discovery.Stop()

	// 等待 channel 关闭
	for range updateCh {
	}

	// 正常停止后，Err 应该为 nil
	if discovery.Err() != nil {
		t.Errorf("Expected nil error after normal stop, got %v", discovery.Err())
	}
}

// TestDiscovery_InitialEntriesEmpty 测试初始数据为空的情况
func TestDiscovery_InitialEntriesEmpty(t *testing.T) {
	cli := newTestClient(t)
	defer cli.Close()

	prefix := testPrefix + "empty-initial/"
	cleanupTestKeys(t, cli, prefix)
	defer cleanupTestKeys(t, cli, prefix)

	discovery := NewEtcdDiscovery[*SimpleEntry](cli, prefix, testUnmarshaller)

	ctx := context.Background()
	entries, updateCh, err := discovery.Watch(ctx)
	if err != nil {
		t.Fatalf("Watch failed: %v", err)
	}

	// 初始数据应该为空
	if len(entries) != 0 {
		t.Errorf("Expected 0 initial entries, got %d", len(entries))
	}

	// 写入数据
	_, err = cli.Put(ctx, prefix+"service1", "value1")
	if err != nil {
		t.Fatalf("Failed to put data: %v", err)
	}

	// 等待更新
	select {
	case allEntries := <-updateCh:
		if len(allEntries) != 1 {
			t.Errorf("Expected 1 entry, got %d", len(allEntries))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Timeout waiting for update")
	}

	discovery.Stop()
}

// TestDiscovery_DeleteNonExistent 测试删除不存在的 key
func TestDiscovery_DeleteNonExistent(t *testing.T) {
	cli := newTestClient(t)
	defer cli.Close()

	prefix := testPrefix + "delete-non-existent/"
	cleanupTestKeys(t, cli, prefix)
	defer cleanupTestKeys(t, cli, prefix)

	ctx := context.Background()

	// 先写入一个数据
	_, err := cli.Put(ctx, prefix+"service1", "value1")
	if err != nil {
		t.Fatalf("Failed to put data: %v", err)
	}

	discovery := NewEtcdDiscovery[*SimpleEntry](cli, prefix, testUnmarshaller)

	entries, updateCh, err := discovery.Watch(ctx)
	if err != nil {
		t.Fatalf("Watch failed: %v", err)
	}

	if len(entries) != 1 {
		t.Errorf("Expected 1 initial entry, got %d", len(entries))
	}

	// 删除一个不存在的 key（不会触发事件）
	_, err = cli.Delete(ctx, prefix+"non-existent")
	if err != nil {
		t.Fatalf("Failed to delete non-existent key: %v", err)
	}

	// 写入新数据以验证 watch 仍然工作
	_, err = cli.Put(ctx, prefix+"service2", "value2")
	if err != nil {
		t.Fatalf("Failed to put data: %v", err)
	}

	// 等待更新
	select {
	case allEntries := <-updateCh:
		if len(allEntries) != 2 {
			t.Errorf("Expected 2 entries, got %d", len(allEntries))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Timeout waiting for update")
	}

	discovery.Stop()
}

// TestDiscovery_UpdateExistingKey 测试更新已存在的 key
func TestDiscovery_UpdateExistingKey(t *testing.T) {
	cli := newTestClient(t)
	defer cli.Close()

	prefix := testPrefix + "update-existing/"
	cleanupTestKeys(t, cli, prefix)
	defer cleanupTestKeys(t, cli, prefix)

	ctx := context.Background()

	// 先写入一个数据
	_, err := cli.Put(ctx, prefix+"service1", "value1")
	if err != nil {
		t.Fatalf("Failed to put data: %v", err)
	}

	discovery := NewEtcdDiscovery[*SimpleEntry](cli, prefix, testUnmarshaller)

	entries, updateCh, err := discovery.Watch(ctx)
	if err != nil {
		t.Fatalf("Watch failed: %v", err)
	}

	if len(entries) != 1 {
		t.Errorf("Expected 1 initial entry, got %d", len(entries))
	}
	if entries[0].RegisterValue() != "value1" {
		t.Errorf("Expected value 'value1', got '%s'", entries[0].RegisterValue())
	}

	// 更新同一个 key
	_, err = cli.Put(ctx, prefix+"service1", "value1-updated")
	if err != nil {
		t.Fatalf("Failed to update data: %v", err)
	}

	// 等待更新
	select {
	case allEntries := <-updateCh:
		// 数量应该仍然是 1
		if len(allEntries) != 1 {
			t.Errorf("Expected 1 entry after update, got %d", len(allEntries))
		}
		// 值应该已更新
		if allEntries[0].RegisterValue() != "value1-updated" {
			t.Errorf("Expected value 'value1-updated', got '%s'", allEntries[0].RegisterValue())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Timeout waiting for update")
	}

	discovery.Stop()
}
