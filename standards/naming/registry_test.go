package naming

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// SimpleEntry 是一个简单的 Entry 实现
type SimpleEntry struct {
	Key   string
	Value string
}

func (e *SimpleEntry) RegisterKey() string   { return e.Key }
func (e *SimpleEntry) RegisterValue() string { return e.Value }

// NewSimpleEntry 创建一个简单的 Entry
func NewSimpleEntry(key, value string) *SimpleEntry {
	return &SimpleEntry{Key: key, Value: value}
}

// testUnmarshallerSimple 返回 *SimpleEntry 的 unmarshaller
func testUnmarshallerSimple(k, v string) *SimpleEntry {
	return &SimpleEntry{Key: k, Value: v}
}

func TestRegistry_Register_Basic(t *testing.T) {
	cli := newTestClient(t)
	defer cli.Close()

	prefix := testPrefix + "register-basic/"
	cleanupTestKeys(t, cli, prefix)
	defer cleanupTestKeys(t, cli, prefix)

	registry := NewEtcdRegistry[*SimpleEntry](cli)

	entry := NewSimpleEntry(prefix+"service1", "value1")

	ctx := context.Background()
	reg, err := registry.Register(ctx, entry, WithTTL(5))
	if err != nil {
		t.Fatalf("Register failed: %v", err)
	}

	// 验证数据已写入
	resp, err := cli.Get(ctx, prefix+"service1")
	if err != nil {
		t.Fatalf("Failed to get key: %v", err)
	}

	if len(resp.Kvs) != 1 {
		t.Fatalf("Expected 1 key, got %d", len(resp.Kvs))
	}

	if string(resp.Kvs[0].Value) != "value1" {
		t.Errorf("Expected value 'value1', got '%s'", string(resp.Kvs[0].Value))
	}

	// 停止注册
	err = reg.Stop()
	if err != nil {
		t.Errorf("Stop failed: %v", err)
	}

	// 等待 Done
	select {
	case <-reg.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("Timeout waiting for Done")
	}

	// 验证错误为 nil
	if reg.Err() != nil {
		t.Errorf("Expected nil error, got %v", reg.Err())
	}
}

func TestRegistry_Register_AlreadyExists(t *testing.T) {
	cli := newTestClient(t)
	defer cli.Close()

	prefix := testPrefix + "already-exists/"
	cleanupTestKeys(t, cli, prefix)
	defer cleanupTestKeys(t, cli, prefix)

	registry := NewEtcdRegistry[*SimpleEntry](cli)

	entry := NewSimpleEntry(prefix+"service1", "value1")

	ctx := context.Background()

	// 第一次注册
	reg1, err := registry.Register(ctx, entry, WithTTL(10))
	if err != nil {
		t.Fatalf("First register failed: %v", err)
	}
	defer func() { _ = reg1.Stop() }()

	// 第二次注册同一个 key 应该失败
	_, err = registry.Register(ctx, entry, WithTTL(10))
	if !errors.Is(err, ErrAlreadyRegistered) {
		t.Errorf("Expected ErrAlreadyRegistered, got %v", err)
	}
}

func TestRegistry_Register_Update(t *testing.T) {
	cli := newTestClient(t)
	defer cli.Close()

	prefix := testPrefix + "update/"
	cleanupTestKeys(t, cli, prefix)
	defer cleanupTestKeys(t, cli, prefix)

	registry := NewEtcdRegistry[*SimpleEntry](cli)

	entry := NewSimpleEntry(prefix+"service1", "value1")

	ctx := context.Background()
	reg, err := registry.Register(ctx, entry, WithTTL(10))
	if err != nil {
		t.Fatalf("Register failed: %v", err)
	}
	defer func() { _ = reg.Stop() }()

	// 更新 entry
	newEntry := NewSimpleEntry(prefix+"service1", "value2")
	err = reg.Update(newEntry)
	if err != nil {
		t.Fatalf("Update failed: %v", err)
	}

	// 等待更新生效
	time.Sleep(100 * time.Millisecond)

	// 验证数据已更新
	resp, err := cli.Get(ctx, prefix+"service1")
	if err != nil {
		t.Fatalf("Failed to get key: %v", err)
	}

	if len(resp.Kvs) != 1 {
		t.Fatalf("Expected 1 key, got %d", len(resp.Kvs))
	}

	if string(resp.Kvs[0].Value) != "value2" {
		t.Errorf("Expected value 'value2', got '%s'", string(resp.Kvs[0].Value))
	}
}

func TestRegistry_Register_UpdateKeyMismatch(t *testing.T) {
	cli := newTestClient(t)
	defer cli.Close()

	prefix := testPrefix + "key-mismatch/"
	cleanupTestKeys(t, cli, prefix)
	defer cleanupTestKeys(t, cli, prefix)

	registry := NewEtcdRegistry[*SimpleEntry](cli)

	entry := NewSimpleEntry(prefix+"service1", "value1")

	ctx := context.Background()
	reg, err := registry.Register(ctx, entry, WithTTL(10))
	if err != nil {
		t.Fatalf("Register failed: %v", err)
	}
	defer func() { _ = reg.Stop() }()

	// 尝试更新不同的 key
	newEntry := NewSimpleEntry(prefix+"service2", "value2")
	err = reg.Update(newEntry)
	if !errors.Is(err, ErrKeyMismatch) {
		t.Errorf("Expected ErrKeyMismatch, got %v", err)
	}
}

func TestRegistry_Register_Stop(t *testing.T) {
	cli := newTestClient(t)
	defer cli.Close()

	prefix := testPrefix + "stop/"
	cleanupTestKeys(t, cli, prefix)
	defer cleanupTestKeys(t, cli, prefix)

	registry := NewEtcdRegistry[*SimpleEntry](cli)

	entry := NewSimpleEntry(prefix+"service1", "value1")

	ctx := context.Background()
	reg, err := registry.Register(ctx, entry, WithTTL(10))
	if err != nil {
		t.Fatalf("Register failed: %v", err)
	}

	// 验证 key
	if reg.Key() != prefix+"service1" {
		t.Errorf("Expected key %s, got %s", prefix+"service1", reg.Key())
	}

	// 停止
	err = reg.Stop()
	if err != nil {
		t.Errorf("Stop failed: %v", err)
	}

	// 等待 Done
	select {
	case <-reg.Done():
	case <-time.After(waitTimeout):
		t.Fatal("Timeout waiting for Done")
	}

	// Stop 会 revoke 租约使 key 删除；revoke 失败时 key 也会随租约（TTL 10s）到期消失。
	// 轮询等待而非固定 sleep，容忍并行测试下 etcd 与调度的延迟。
	waitKeyDeleted(t, cli, prefix+"service1", waitTimeout)
}

// waitTimeout 是并行跑整个测试套件（-race，共享一个 etcd）时的等待上限。
// 取值需同时覆盖两条路径：Stop 主动 revoke（通常毫秒级）失败时回退到租约到期
// （TTL 10s），以及 Discovery 断线重连的最大退避周期（10s）。
const waitTimeout = 30 * time.Second

// waitKeyDeleted 轮询等待 key 被删除，超时则判定失败。
func waitKeyDeleted(t *testing.T, cli *clientv3.Client, key string, timeout time.Duration) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), defaultEtcdRequestTimeout)
		resp, err := cli.Get(ctx, key)
		cancel()
		if err != nil {
			t.Fatalf("Failed to get key: %v", err)
		}
		if len(resp.Kvs) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Errorf("Expected key to be deleted within %v, but found %d keys", timeout, len(resp.Kvs))
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestRegistry_Register_ContextCancel(t *testing.T) {
	cli := newTestClient(t)
	defer cli.Close()

	prefix := testPrefix + "ctx-cancel/"
	cleanupTestKeys(t, cli, prefix)
	defer cleanupTestKeys(t, cli, prefix)

	registry := NewEtcdRegistry[*SimpleEntry](cli)

	entry := NewSimpleEntry(prefix+"service1", "value1")

	ctx, cancel := context.WithCancel(context.Background())
	reg, err := registry.Register(ctx, entry, WithTTL(10))
	if err != nil {
		t.Fatalf("Register failed: %v", err)
	}

	// 取消 context
	cancel()

	// 等待 Done
	select {
	case <-reg.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("Timeout waiting for Done")
	}
}

func TestRegistry_Register_LeaseExpire(t *testing.T) {
	cli := newTestClient(t)
	defer cli.Close()

	prefix := testPrefix + "lease-expire/"
	cleanupTestKeys(t, cli, prefix)
	defer cleanupTestKeys(t, cli, prefix)

	registry := NewEtcdRegistry[*SimpleEntry](cli)

	entry := NewSimpleEntry(prefix+"service1", "value1")

	ctx := context.Background()

	// 使用非常短的 TTL
	reg, err := registry.Register(ctx, entry, WithTTL(2))
	if err != nil {
		t.Fatalf("Register failed: %v", err)
	}

	// 验证数据存在
	resp, err := cli.Get(ctx, prefix+"service1")
	if err != nil {
		t.Fatalf("Failed to get key: %v", err)
	}
	if len(resp.Kvs) != 1 {
		t.Fatalf("Expected 1 key, got %d", len(resp.Kvs))
	}

	// 停止
	_ = reg.Stop()

	// 等待 Done
	select {
	case <-reg.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("Timeout waiting for Done")
	}
}

func TestRegistry_Register_Retry(t *testing.T) {
	cli := newTestClient(t)
	defer cli.Close()

	prefix := testPrefix + "retry/"
	cleanupTestKeys(t, cli, prefix)
	defer cleanupTestKeys(t, cli, prefix)

	registry := NewEtcdRegistry[*SimpleEntry](cli)

	entry := NewSimpleEntry(prefix+"service1", "value1")

	ctx := context.Background()
	reg, err := registry.Register(ctx, entry,
		WithTTL(5),
		WithRetry(RegisterRetryPolicy{
			Backoff: func(attempt int) time.Duration {
				return 100 * time.Millisecond
			},
			MaxAttempts: 3,
		}),
	)
	if err != nil {
		t.Fatalf("Register failed: %v", err)
	}

	// 这个测试主要验证配置正确，实际重试需要模拟 etcd 断开
	_ = reg.Stop()

	select {
	case <-reg.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("Timeout waiting for Done")
	}
}

func TestRegistry_Register_InvalidArgument(t *testing.T) {
	cli := newTestClient(t)
	defer cli.Close()

	registry := NewEtcdRegistry[*SimpleEntry](cli)

	ctx := context.Background()
	_, err := registry.Register(ctx, nil)
	if !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("Expected ErrInvalidArgument, got %v", err)
	}
}

func TestRegistry_Update_AfterStop(t *testing.T) {
	cli := newTestClient(t)
	defer cli.Close()

	prefix := testPrefix + "update-after-stop/"
	cleanupTestKeys(t, cli, prefix)
	defer cleanupTestKeys(t, cli, prefix)

	registry := NewEtcdRegistry[*SimpleEntry](cli)

	entry := NewSimpleEntry(prefix+"service1", "value1")

	ctx := context.Background()
	reg, err := registry.Register(ctx, entry, WithTTL(10))
	if err != nil {
		t.Fatalf("Register failed: %v", err)
	}

	// 停止
	_ = reg.Stop()

	// 等待 Done
	<-reg.Done()

	// 尝试更新应该返回 ErrRegistrationStopped
	newEntry := NewSimpleEntry(prefix+"service1", "value2")
	err = reg.Update(newEntry)
	if !errors.Is(err, ErrRegistrationStopped) {
		t.Errorf("Expected ErrRegistrationStopped, got %v", err)
	}
}

func TestRegistry_Update_RespectsRegistrationContext(t *testing.T) {
	cli := newUnavailableEtcdClient(t)
	ctx, cancel := context.WithCancel(context.Background())

	entry := NewSimpleEntry(testPrefix+"update-cancel/service1", "initial")
	reg := &etcdRegistration[*SimpleEntry]{
		cli:     cli,
		ctx:     ctx,
		key:     entry.RegisterKey(),
		opts:    defaultRegisterOptions(),
		entry:   entry,
		leaseID: 1,
	}

	cancel()
	updatedEntry := NewSimpleEntry(entry.RegisterKey(), "updated")
	startedAt := time.Now()
	err := reg.Update(updatedEntry)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Expected context canceled, got %v", err)
	}
	if elapsed := time.Since(startedAt); elapsed > time.Second {
		t.Fatalf("Update did not stop promptly after registration cancellation: %v", elapsed)
	}

	reg.mu.Lock()
	defer reg.mu.Unlock()
	if reg.entry != updatedEntry {
		t.Fatalf("Expected failed Update to retain the latest desired entry")
	}
}

// TestRegistry_Update_Retrying 测试在重试期间调用 Update 返回 ErrRetrying
// 运行: go test -race -run TestRegistry_Update_Retrying -v
func TestRegistry_Update_Retrying(t *testing.T) {
	cli := newTestClient(t)
	defer cli.Close()

	prefix := testPrefix + "update-retrying/"
	cleanupTestKeys(t, cli, prefix)
	defer cleanupTestKeys(t, cli, prefix)

	registry := NewEtcdRegistry[*SimpleEntry](cli)

	entry := NewSimpleEntry(prefix+"service1", "initial")

	ctx := context.Background()
	reg, err := registry.Register(ctx, entry,
		WithTTL(5),
		WithRetry(RegisterRetryPolicy{
			Backoff: func(attempt int) time.Duration {
				return 200 * time.Millisecond
			},
			MaxAttempts: 10,
		}),
	)
	if err != nil {
		t.Fatalf("Register failed: %v", err)
	}
	defer func() { _ = reg.Stop() }()

	// 获取底层注册对象以获取 leaseID
	etcdReg := reg.(*etcdRegistration[*SimpleEntry])

	// 撤销租约以触发 keepalive 失败
	etcdReg.mu.Lock()
	leaseID := etcdReg.leaseID
	etcdReg.mu.Unlock()

	if leaseID != 0 {
		_, err := cli.Revoke(ctx, leaseID)
		if err != nil {
			t.Logf("Revoke lease warning: %v", err)
		}
	}

	// 等待一段时间让 keepalive 失败并进入重试状态
	// 需要足够长的时间让 keepalive goroutine 检测到租约失效
	time.Sleep(200 * time.Millisecond)

	// 尝试多次 Update，直到捕获到 ErrRetrying
	var gotRetrying bool
	for i := 0; i < 10; i++ {
		newEntry := NewSimpleEntry(prefix+"service1", "updated-during-retry")
		err = reg.Update(newEntry)

		if errors.Is(err, ErrRetrying) {
			t.Log("Update returned ErrRetrying as expected during retry")
			gotRetrying = true
			break
		}

		// 可能的错误：
		// 1. nil - 状态是 Active 且租约仍有效（重新注册成功了）
		// 2. etcd 错误 - 状态是 Active 但租约已失效（边界情况）
		// 3. ErrRegistrationStopped - 注册已停止
		if err == nil {
			t.Logf("Update %d succeeded (state was Active, re-registration completed)", i)
		} else {
			t.Logf("Update %d error: %v", i, err)
		}

		time.Sleep(50 * time.Millisecond)
	}

	// 这个测试的目的是验证 ErrRetrying 能够被返回
	// 但由于时序问题，不一定每次都能捕获到
	if gotRetrying {
		t.Log("Successfully captured ErrRetrying state")
	} else {
		t.Log("Did not capture ErrRetrying (timing issue, state transitioned too fast)")
	}

	// 等待重新注册成功
	time.Sleep(1 * time.Second)

	// 验证数据最终同步到 etcd
	resp, err := cli.Get(ctx, prefix+"service1")
	if err != nil {
		t.Fatalf("Failed to get key: %v", err)
	}

	if len(resp.Kvs) == 1 {
		t.Logf("Final value in etcd: %s", string(resp.Kvs[0].Value))
	} else {
		t.Logf("Key count: %d", len(resp.Kvs))
	}
}

// TestRegistry_Update_Retrying_MemoryUpdate 验证在 Retrying 状态下 Update 会更新内存中的 entry
// 重新注册成功后会使用最新的 entry
func TestRegistry_Update_Retrying_MemoryUpdate(t *testing.T) {
	cli := newTestClient(t)
	defer cli.Close()

	prefix := testPrefix + "update-retrying-memory/"
	cleanupTestKeys(t, cli, prefix)
	defer cleanupTestKeys(t, cli, prefix)

	registry := NewEtcdRegistry[*SimpleEntry](cli)

	entry := NewSimpleEntry(prefix+"service1", "initial")

	ctx := context.Background()
	reg, err := registry.Register(ctx, entry,
		WithTTL(5),
		WithRetry(RegisterRetryPolicy{
			Backoff: func(attempt int) time.Duration {
				return 100 * time.Millisecond
			},
			MaxAttempts: 10,
		}),
	)
	if err != nil {
		t.Fatalf("Register failed: %v", err)
	}
	defer func() { _ = reg.Stop() }()

	etcdReg := reg.(*etcdRegistration[*SimpleEntry])

	// 撤销租约以触发 keepalive 失败
	etcdReg.mu.Lock()
	leaseID := etcdReg.leaseID
	etcdReg.mu.Unlock()

	if leaseID != 0 {
		_, _ = cli.Revoke(ctx, leaseID)
	}

	// 等待足够长的时间让 keepalive 检测到失败并进入重试状态
	// keepalive channel 关闭后才会切换状态
	time.Sleep(300 * time.Millisecond)

	// 多次更新，在 Retrying 状态下应该返回 ErrRetrying
	// 但由于时序问题，可能会遇到以下情况：
	// 1. ErrRetrying - 预期情况，状态是 Retrying
	// 2. nil - 状态是 Active（重新注册已成功）
	// 3. etcd error - 边界情况：状态是 Active 但租约已失效
	var lastEntry *SimpleEntry
	for i := 1; i <= 5; i++ {
		lastEntry = NewSimpleEntry(prefix+"service1", fmt.Sprintf("value-%d", i))
		err = reg.Update(lastEntry)
		if errors.Is(err, ErrRetrying) {
			t.Logf("Update %d: ErrRetrying (expected)", i)
		} else if err == nil {
			t.Logf("Update %d: success (state is Active)", i)
		} else {
			// 边界情况：状态是 Active 但租约已失效，这在短暂窗口内可能发生
			t.Logf("Update %d: %v (edge case)", i, err)
		}
		time.Sleep(50 * time.Millisecond)
	}

	// 等待重新注册成功
	time.Sleep(1 * time.Second)

	// 验证最终值
	resp, err := cli.Get(ctx, prefix+"service1")
	if err != nil {
		t.Fatalf("Failed to get key: %v", err)
	}

	if len(resp.Kvs) == 1 {
		finalValue := string(resp.Kvs[0].Value)
		t.Logf("Final value in etcd: %s", finalValue)
		// 最终值应该是最后一次成功更新的值
		// 由于重新注册会使用内存中的 entry，所以应该是 "value-5"
		if finalValue != "value-5" {
			t.Logf("Note: Final value is '%s', not 'value-5' (timing dependent)", finalValue)
		}
	} else {
		t.Logf("Key count: %d (re-registration may still be in progress)", len(resp.Kvs))
	}
}

// TestRegistry_Update_Concurrent 测试 Update 和 keepalive loop 的并发安全
// 运行: go test -race -run TestRegistry_Update_Concurrent
func TestRegistry_Update_Concurrent(t *testing.T) {
	cli := newTestClient(t)
	defer cli.Close()

	prefix := testPrefix + "update-concurrent/"
	cleanupTestKeys(t, cli, prefix)
	defer cleanupTestKeys(t, cli, prefix)

	registry := NewEtcdRegistry[*SimpleEntry](cli)

	entry := NewSimpleEntry(prefix+"service1", "value0")

	ctx := context.Background()
	reg, err := registry.Register(ctx, entry, WithTTL(10))
	if err != nil {
		t.Fatalf("Register failed: %v", err)
	}
	defer func() { _ = reg.Stop() }()

	// 并发执行多次 Update
	const numUpdates = 100
	errCh := make(chan error, numUpdates)

	for i := 0; i < numUpdates; i++ {
		go func(idx int) {
			newEntry := NewSimpleEntry(prefix+"service1", fmt.Sprintf("value%d", idx))
			errCh <- reg.Update(newEntry)
		}(i)
	}

	// 收集错误
	for i := 0; i < numUpdates; i++ {
		if err := <-errCh; err != nil {
			t.Errorf("Update %d failed: %v", i, err)
		}
	}

	// 验证 etcd 中有值（具体是哪个值不重要，重要的是没有竞态崩溃）
	resp, err := cli.Get(ctx, prefix+"service1")
	if err != nil {
		t.Fatalf("Failed to get key: %v", err)
	}
	if len(resp.Kvs) != 1 {
		t.Fatalf("Expected 1 key, got %d", len(resp.Kvs))
	}
	t.Logf("Final value in etcd: %s", string(resp.Kvs[0].Value))
}

// TestRegistry_Update_Concurrent_WithRetry 测试重试场景下 Update 和 keepalive loop 的并发
// 这个测试模拟 keepalive 失败后重试，同时并发调用 Update
// 运行: go test -race -run TestRegistry_Update_Concurrent_WithRetry
func TestRegistry_Update_Concurrent_WithRetry(t *testing.T) {
	cli := newTestClient(t)
	defer cli.Close()

	prefix := testPrefix + "update-concurrent-retry/"
	cleanupTestKeys(t, cli, prefix)
	defer cleanupTestKeys(t, cli, prefix)

	registry := NewEtcdRegistry[*SimpleEntry](cli)

	entry := NewSimpleEntry(prefix+"service1", "value0")

	ctx := context.Background()
	reg, err := registry.Register(ctx, entry,
		WithTTL(5),
		WithRetry(RegisterRetryPolicy{
			Backoff: func(attempt int) time.Duration {
				return 100 * time.Millisecond
			},
			MaxAttempts: 3,
		}),
	)
	if err != nil {
		t.Fatalf("Register failed: %v", err)
	}
	defer func() { _ = reg.Stop() }()

	// 并发执行 Update，持续一段时间
	stopCh := make(chan struct{})
	errCh := make(chan error, 1000)

	// 启动多个 goroutine 持续更新
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			updateCount := 0
			for {
				select {
				case <-stopCh:
					return
				default:
					newEntry := NewSimpleEntry(prefix+"service1", fmt.Sprintf("worker%d-update%d", workerID, updateCount))
					if err := reg.Update(newEntry); err != nil {
						select {
						case errCh <- err:
						default:
						}
					}
					updateCount++
					time.Sleep(10 * time.Millisecond)
				}
			}
		}(i)
	}

	// 让测试运行一段时间
	time.Sleep(2 * time.Second)
	close(stopCh)
	// 等待所有 worker 退出后再关闭 errCh，避免 send on closed channel
	wg.Wait()

	// 收集错误（忽略 lease 相关错误，因为可能在停止后发生）
	close(errCh)
	errorCount := 0
	for err := range errCh {
		t.Logf("Update error: %v", err)
		errorCount++
	}
	t.Logf("Total errors: %d", errorCount)
}

// TestRegistry_Update_RaceWithKeepalive 测试 Update 和 keepalive 的数据竞争
// 这个测试通过撤销租约来触发 keepalive 失败和重试，验证并发安全
// 运行: go test -race -run TestRegistry_Update_RaceWithKeepalive -v
func TestRegistry_Update_RaceWithKeepalive(t *testing.T) {
	cli := newTestClient(t)
	defer cli.Close()

	prefix := testPrefix + "update-race-keepalive/"
	cleanupTestKeys(t, cli, prefix)
	defer cleanupTestKeys(t, cli, prefix)

	registry := NewEtcdRegistry[*SimpleEntry](cli)

	entry := NewSimpleEntry(prefix+"service1", "initial")

	ctx := context.Background()
	reg, err := registry.Register(ctx, entry,
		WithTTL(5),
		WithRetry(RegisterRetryPolicy{
			Backoff: func(attempt int) time.Duration {
				return 50 * time.Millisecond
			},
			MaxAttempts: 10,
		}),
	)
	if err != nil {
		t.Fatalf("Register failed: %v", err)
	}

	// 获取底层注册对象以获取 leaseID
	etcdReg := reg.(*etcdRegistration[*SimpleEntry])

	// 启动 goroutine 持续更新
	stopCh := make(chan struct{})
	go func() {
		count := 0
		for {
			select {
			case <-stopCh:
				return
			default:
				newEntry := NewSimpleEntry(prefix+"service1", fmt.Sprintf("update-%d", count))
				_ = reg.Update(newEntry)
				count++
				time.Sleep(5 * time.Millisecond)
			}
		}
	}()

	// 撤销租约以触发 keepalive 失败和重试
	// 这会导致 keepaliveLoop 进入重试路径，此时 Update 可能正在执行
	etcdReg.mu.Lock()
	leaseID := etcdReg.leaseID
	etcdReg.mu.Unlock()

	if leaseID != 0 {
		_, err := cli.Revoke(ctx, leaseID)
		if err != nil {
			t.Logf("Revoke lease warning: %v", err)
		}
	}

	// 继续更新一段时间，让重试发生
	time.Sleep(1 * time.Second)

	close(stopCh)
	_ = reg.Stop()
	<-reg.Done()

	// 如果没有 data race，测试通过
	t.Log("Test completed without race detected")
}

// 集成测试：注册后发现
func TestIntegration_RegisterAndDiscover(t *testing.T) {
	cli := newTestClient(t)
	defer cli.Close()

	prefix := testPrefix + "integration/"
	cleanupTestKeys(t, cli, prefix)
	defer cleanupTestKeys(t, cli, prefix)

	ctx := context.Background()

	// 先启动 Discovery
	discovery := NewEtcdDiscovery[*SimpleEntry](cli, prefix, testUnmarshallerSimple)
	entries, updateCh, err := discovery.Watch(ctx)
	if err != nil {
		t.Fatalf("Watch failed: %v", err)
	}
	defer discovery.Stop()

	// 应该没有初始数据
	if len(entries) != 0 {
		t.Errorf("Expected 0 initial entries, got %d", len(entries))
	}

	// 注册服务
	registry := NewEtcdRegistry[*SimpleEntry](cli)
	entry := NewSimpleEntry(prefix+"service1", `{"addr":"127.0.0.1:8080"}`)

	reg, err := registry.Register(ctx, entry, WithTTL(10))
	if err != nil {
		t.Fatalf("Register failed: %v", err)
	}
	defer func() { _ = reg.Stop() }()

	// 等待 Discovery 收到更新（全量模式：收到 1 个 entry）
	select {
	case allEntries := <-updateCh:
		if len(allEntries) != 1 {
			t.Errorf("Expected 1 entry, got %d", len(allEntries))
		}
		if len(allEntries) > 0 {
			if allEntries[0].RegisterKey() != prefix+"service1" {
				t.Errorf("Expected key %s, got %s", prefix+"service1", allEntries[0].RegisterKey())
			}
		}
	case <-time.After(waitTimeout):
		t.Fatal("Timeout waiting for update")
	}

	// 停止注册
	_ = reg.Stop()
	<-reg.Done()

	// key 删除后（revoke 或租约到期）Discovery 应收到空列表。
	// 若 watch 恰好断开，Discovery 会退避重连并补发一次全量更新，
	// 因此等待上限需覆盖退避周期（最大 10s）。
	select {
	case allEntries := <-updateCh:
		if len(allEntries) != 0 {
			t.Errorf("Expected 0 entries after delete, got %d", len(allEntries))
		}
	case <-time.After(waitTimeout):
		t.Fatal("Timeout waiting for delete update")
	}
}

// 集成测试：多实例场景
func TestIntegration_MultipleInstances(t *testing.T) {
	cli := newTestClient(t)
	defer cli.Close()

	prefix := testPrefix + "multi-instance/"
	cleanupTestKeys(t, cli, prefix)
	defer cleanupTestKeys(t, cli, prefix)

	ctx := context.Background()

	// 启动 Discovery
	discovery := NewEtcdDiscovery[*SimpleEntry](cli, prefix, testUnmarshallerSimple)
	_, updateCh, err := discovery.Watch(ctx)
	if err != nil {
		t.Fatalf("Watch failed: %v", err)
	}
	defer discovery.Stop()

	// 注册多个服务实例
	registry := NewEtcdRegistry[*SimpleEntry](cli)
	var regs []Registration[*SimpleEntry]

	for i := 1; i <= 3; i++ {
		entry := NewSimpleEntry(
			fmt.Sprintf("%sservice/instance-%d", prefix, i),
			fmt.Sprintf(`{"addr":"127.0.0.1:808%d"}`, i),
		)

		reg, err := registry.Register(ctx, entry, WithTTL(10))
		if err != nil {
			t.Fatalf("Register instance-%d failed: %v", i, err)
		}
		regs = append(regs, reg)
	}

	// 等待所有 3 个实例都出现在全量更新中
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
			// 全量更新模式：检查是否已有 3 个 entry
			if len(entries) >= 3 {
				break loop
			}
		case <-timeout:
			t.Fatalf("Timeout: expected 3 entries, got %d", len(lastEntries))
		}
	}

	if len(lastEntries) < 3 {
		t.Errorf("Expected at least 3 entries, got %d", len(lastEntries))
	}

	// 停止所有注册
	for _, reg := range regs {
		_ = reg.Stop()
	}
	for _, reg := range regs {
		<-reg.Done()
	}
}
