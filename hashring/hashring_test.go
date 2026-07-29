package hashring

import (
	"context"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/legamerdc/hive/provider"
)

// mockNodeEntry 模拟 NodeEntryI
type mockNodeEntry struct {
	registerKey   string
	registerValue string
	grpcAddr      string
	migrating     bool
	createTs      int64
}

func (m *mockNodeEntry) RegisterKey() string    { return m.registerKey }
func (m *mockNodeEntry) RegisterValue() string  { return m.registerValue }
func (m *mockNodeEntry) GrpcAddr() string       { return m.grpcAddr }
func (m *mockNodeEntry) IsMigrating() bool      { return m.migrating }
func (m *mockNodeEntry) SetMigrating()          { m.migrating = true }
func (m *mockNodeEntry) CreateTimestamp() int64 { return m.createTs }
func (m *mockNodeEntry) Clone() provider.NodeEntryI {
	return &mockNodeEntry{m.registerKey, m.registerValue, m.grpcAddr, m.migrating, m.createTs}
}

// mockNodeDiscovery 模拟 NodeDiscoveryI
type mockNodeDiscovery struct {
	mu      sync.Mutex
	hosts   []provider.NodeEntryI
	updates chan []provider.NodeEntryI
	stopped bool
}

func newMockNodeDiscovery(hosts []provider.NodeEntryI) *mockNodeDiscovery {
	return &mockNodeDiscovery{
		hosts:   hosts,
		updates: make(chan []provider.NodeEntryI, 10),
	}
}

func (m *mockNodeDiscovery) Watch(ctx context.Context) ([]provider.NodeEntryI, <-chan []provider.NodeEntryI, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.hosts, m.updates, nil
}

func (m *mockNodeDiscovery) Stop() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.stopped {
		m.stopped = true
		close(m.updates)
	}
}

func (m *mockNodeDiscovery) Copy() provider.NodeDiscoveryI {
	m.mu.Lock()
	defer m.mu.Unlock()
	return newMockNodeDiscovery(m.hosts)
}

func (m *mockNodeDiscovery) SendUpdate(hosts []provider.NodeEntryI) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.stopped {
		m.updates <- hosts
	}
}

// =============================================================================
// ring 结构体测试
// =============================================================================

// TestNewRing_Basic 测试基本创建
func TestNewRing_Basic(t *testing.T) {
	me := &mockNodeEntry{registerKey: "me", grpcAddr: "localhost:8080", createTs: 1000}
	hosts := []provider.NodeEntryI{
		&mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8081", createTs: 1001},
		&mockNodeEntry{registerKey: "node2", grpcAddr: "localhost:8082", createTs: 1002},
	}

	r := newRing(me, hosts, nil)

	// 验证 hostMap 包含所有节点
	if len(r.hostMap) != 3 {
		t.Errorf("hostMap len = %d, want 3", len(r.hostMap))
	}

	// 验证包含本节点
	if r.hostMap["me"] == nil {
		t.Error("hostMap should contain me")
	}
	if r.hostMap["node1"] == nil {
		t.Error("hostMap should contain node1")
	}
	if r.hostMap["node2"] == nil {
		t.Error("hostMap should contain node2")
	}
}

// TestNewRing_ExcludeMigrating 测试排除迁移节点
func TestNewRing_ExcludeMigrating(t *testing.T) {
	me := &mockNodeEntry{registerKey: "me", grpcAddr: "localhost:8080", createTs: 1000}
	hosts := []provider.NodeEntryI{
		&mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8081", createTs: 1001},
		&mockNodeEntry{registerKey: "node2", grpcAddr: "localhost:8082", createTs: 1002, migrating: true},
	}

	r := newRing(me, hosts, nil)

	// 迁移节点应该在 hostMap 中但不在哈希环中
	if r.hostMap["node2"] == nil {
		t.Error("hostMap should contain migrating node")
	}

	// 多次 pick，node2 不应该被选中
	for i := range 100 {
		host := r.GetHostByKey("key-" + string(rune(i)))
		if host == "node2" {
			t.Error("migrating node should not be in hash ring")
		}
	}
}

// TestNewRing_IncludeMe 测试包含本节点
func TestNewRing_IncludeMe(t *testing.T) {
	me := &mockNodeEntry{registerKey: "me", grpcAddr: "localhost:8080", createTs: 1000}
	hosts := []provider.NodeEntryI{}

	r := newRing(me, hosts, nil)

	// 只有本节点
	if len(r.hostMap) != 1 {
		t.Errorf("hostMap len = %d, want 1", len(r.hostMap))
	}
	if r.hostMap["me"] == nil {
		t.Error("hostMap should contain me")
	}
}

// TestNewRing_NilMe 测试 me 为 nil
func TestNewRing_NilMe(t *testing.T) {
	hosts := []provider.NodeEntryI{
		&mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8081", createTs: 1001},
	}

	r := newRing(nil, hosts, nil)

	if r.myhost != nil {
		t.Error("myhost should be nil")
	}
	if len(r.hostMap) != 1 {
		t.Errorf("hostMap len = %d, want 1", len(r.hostMap))
	}
}

// TestRing_GetMyHost 测试获取本节点
func TestRing_GetMyHost(t *testing.T) {
	me := &mockNodeEntry{registerKey: "me", grpcAddr: "localhost:8080", createTs: 1000}
	r := newRing(me, nil, nil)

	got := r.GetMyHost()
	if got == nil {
		t.Fatal("GetMyHost() returned nil")
	}
	if got.RegisterKey() != "me" {
		t.Errorf("GetMyHost().RegisterKey() = %s, want me", got.RegisterKey())
	}
}

// TestRing_GetHostByKey 测试路由选择
func TestRing_GetHostByKey(t *testing.T) {
	me := &mockNodeEntry{registerKey: "me", grpcAddr: "localhost:8080", createTs: 1000}
	hosts := []provider.NodeEntryI{
		&mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8081", createTs: 1001},
		&mockNodeEntry{registerKey: "node2", grpcAddr: "localhost:8082", createTs: 1002},
	}

	r := newRing(me, hosts, nil)

	// 相同的 key 应该返回相同的 host
	host1 := r.GetHostByKey("test-key")
	host2 := r.GetHostByKey("test-key")
	if host1 != host2 {
		t.Errorf("same key should return same host, got %s and %s", host1, host2)
	}
}

// TestRing_GetHostByKey_Empty 测试空环
func TestRing_GetHostByKey_Empty(t *testing.T) {
	r := newRing(nil, nil, nil)

	host := r.GetHostByKey("test-key")
	if host != "" {
		t.Errorf("GetHostByKey() on empty ring = %s, want empty", host)
	}
}

// TestRing_HostExist_Found 测试节点存在
func TestRing_HostExist_Found(t *testing.T) {
	me := &mockNodeEntry{registerKey: "me", grpcAddr: "localhost:8080", createTs: 1000}
	hosts := []provider.NodeEntryI{
		&mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8081", createTs: 1001},
	}

	r := newRing(me, hosts, nil)

	// 节点存在且时间戳匹配
	if !r.HostExist("node1", 1001) {
		t.Error("HostExist() = false, want true")
	}
	if !r.HostExist("me", 1000) {
		t.Error("HostExist(me) = false, want true")
	}
}

// TestRing_HostExist_WrongTs 测试时间戳不匹配
func TestRing_HostExist_WrongTs(t *testing.T) {
	me := &mockNodeEntry{registerKey: "me", grpcAddr: "localhost:8080", createTs: 1000}
	hosts := []provider.NodeEntryI{
		&mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8081", createTs: 1001},
	}

	r := newRing(me, hosts, nil)

	// 节点存在但时间戳不匹配（模拟节点重启）
	if r.HostExist("node1", 2000) {
		t.Error("HostExist() with wrong ts = true, want false")
	}
}

// TestRing_HostExist_NotFound 测试节点不存在
func TestRing_HostExist_NotFound(t *testing.T) {
	me := &mockNodeEntry{registerKey: "me", grpcAddr: "localhost:8080", createTs: 1000}
	r := newRing(me, nil, nil)

	if r.HostExist("nonexistent", 1000) {
		t.Error("HostExist() for nonexistent = true, want false")
	}
}

// TestRing_String 测试字符串表示
func TestRing_String(t *testing.T) {
	me := &mockNodeEntry{registerKey: "me", grpcAddr: "localhost:8080", createTs: 1000}
	hosts := []provider.NodeEntryI{
		&mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8081", createTs: 1001},
	}

	r := newRing(me, hosts, nil)
	s := r.String()

	if s == "" {
		t.Error("String() returned empty")
	}
}

// =============================================================================
// 突然死亡保护测试
// =============================================================================

// TestSuddenDeath_Trigger 测试触发条件
func TestSuddenDeath_Trigger(t *testing.T) {
	me := &mockNodeEntry{registerKey: "me", grpcAddr: "localhost:8080", createTs: 1000}
	hosts := []provider.NodeEntryI{
		&mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8081", createTs: 1001},
	}

	r1 := newRing(me, hosts, nil)

	// 节点突然消失（非迁移状态）
	r2 := newRing(me, []provider.NodeEntryI{}, r1)

	// 应该触发突然死亡保护
	if !r2.IsSuddenDeath("node1") {
		t.Error("IsSuddenDeath(node1) = false, want true")
	}
}

// TestSuddenDeath_NotTriggerMigrating 测试迁移不触发
func TestSuddenDeath_NotTriggerMigrating(t *testing.T) {
	me := &mockNodeEntry{registerKey: "me", grpcAddr: "localhost:8080", createTs: 1000}
	hosts := []provider.NodeEntryI{
		&mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8081", createTs: 1001, migrating: true},
	}

	r1 := newRing(me, hosts, nil)

	// 迁移节点消失
	r2 := newRing(me, []provider.NodeEntryI{}, r1)

	// 不应该触发突然死亡保护
	if r2.IsSuddenDeath("node1") {
		t.Error("IsSuddenDeath(migrating node) = true, want false")
	}
}

// TestSuddenDeath_InProtection 测试保护期内
func TestSuddenDeath_InProtection(t *testing.T) {
	me := &mockNodeEntry{registerKey: "me", grpcAddr: "localhost:8080", createTs: 1000}
	hosts := []provider.NodeEntryI{
		&mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8081", createTs: 1001},
	}

	r1 := newRing(me, hosts, nil)
	r2 := newRing(me, []provider.NodeEntryI{}, r1)

	// 立即检查，应该在保护期内
	if !r2.IsSuddenDeath("node1") {
		t.Error("IsSuddenDeath() = false, should be in protection")
	}
}

// TestSuddenDeath_NodeReappear 测试节点重现
func TestSuddenDeath_NodeReappear(t *testing.T) {
	me := &mockNodeEntry{registerKey: "me", grpcAddr: "localhost:8080", createTs: 1000}
	hosts := []provider.NodeEntryI{
		&mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8081", createTs: 1001},
	}

	r1 := newRing(me, hosts, nil)

	// 节点消失
	r2 := newRing(me, []provider.NodeEntryI{}, r1)
	if !r2.IsSuddenDeath("node1") {
		t.Error("node1 should be in sudden death")
	}

	// 节点重新出现
	r3 := newRing(me, hosts, r2)

	// 突然死亡记录应该被清除
	if r3.IsSuddenDeath("node1") {
		t.Error("sudden death record should be cleared when node reappears")
	}
}

// TestSuddenDeath_Inherit 测试继承上一轮
func TestSuddenDeath_Inherit(t *testing.T) {
	me := &mockNodeEntry{registerKey: "me", grpcAddr: "localhost:8080", createTs: 1000}
	hosts := []provider.NodeEntryI{
		&mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8081", createTs: 1001},
		&mockNodeEntry{registerKey: "node2", grpcAddr: "localhost:8082", createTs: 1002},
	}

	r1 := newRing(me, hosts, nil)

	// node1 突然消失
	hostsWithoutNode1 := []provider.NodeEntryI{
		&mockNodeEntry{registerKey: "node2", grpcAddr: "localhost:8082", createTs: 1002},
	}
	r2 := newRing(me, hostsWithoutNode1, r1)

	// node2 也突然消失
	r3 := newRing(me, []provider.NodeEntryI{}, r2)

	// 两个节点都应该在突然死亡保护中
	if !r3.IsSuddenDeath("node1") {
		t.Error("node1 sudden death should be inherited")
	}
	if !r3.IsSuddenDeath("node2") {
		t.Error("node2 should be in sudden death")
	}
}

// TestSuddenDeath_NotExist 测试不存在的节点
func TestSuddenDeath_NotExist(t *testing.T) {
	me := &mockNodeEntry{registerKey: "me", grpcAddr: "localhost:8080", createTs: 1000}
	r := newRing(me, nil, nil)

	if r.IsSuddenDeath("nonexistent") {
		t.Error("IsSuddenDeath(nonexistent) = true, want false")
	}
}

// =============================================================================
// Hashring 管理器测试
// =============================================================================

// TestHashring_New 测试创建管理器
func TestHashring_New(t *testing.T) {
	me := &mockNodeEntry{registerKey: "me", grpcAddr: "localhost:8080", createTs: 1000}
	hosts := []provider.NodeEntryI{
		&mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8081", createTs: 1001},
	}
	discovery := newMockNodeDiscovery(hosts)

	ctx := t.Context()

	hr, err := New(ctx, discovery, me)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	// 应该收到初始 ring
	select {
	case r := <-hr.GetUpdateRing():
		if r == nil {
			t.Error("initial ring is nil")
		}
		if r.GetMyHost() == nil || r.GetMyHost().RegisterKey() != "me" {
			t.Error("initial ring has wrong myhost")
		}
	case <-time.After(time.Second):
		t.Error("timeout waiting for initial ring")
	}

	hr.Stop()
}

// TestHashring_Watch 测试监听更新
func TestHashring_Watch(t *testing.T) {
	me := &mockNodeEntry{registerKey: "me", grpcAddr: "localhost:8080", createTs: 1000}
	hosts := []provider.NodeEntryI{
		&mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8081", createTs: 1001},
	}
	discovery := newMockNodeDiscovery(hosts)

	ctx := t.Context()

	hr, err := New(ctx, discovery, me)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	defer hr.Stop()

	// 消费初始 ring
	<-hr.GetUpdateRing()

	// 发送更新
	newHosts := []provider.NodeEntryI{
		&mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8081", createTs: 1001},
		&mockNodeEntry{registerKey: "node2", grpcAddr: "localhost:8082", createTs: 1002},
	}
	discovery.SendUpdate(newHosts)

	// 等待接收更新
	select {
	case r := <-hr.GetUpdateRing():
		if r == nil {
			t.Error("updated ring is nil")
		}
		// 新 ring 应该包含 node2
		if !r.HostExist("node2", 1002) {
			t.Error("updated ring should contain node2")
		}
	case <-time.After(time.Second):
		t.Error("timeout waiting for ring update")
	}
}

// TestHashring_AsyncConsumerConvergesToLatest 验证 doLast worker 对 hr.r 的异步读写
// 不会让下游拿到错误结果：并发地持续发送更新并消费 updateChan 时，消费者最终收敛到
// 的 ring 必须反映最后一次发送的节点集（即 doLast worker 计算并投递的是最新数据，
// 而非被撕裂/过期的中间态）。
//
// 说明：此处 discovery 使用 mock —— 它是 hashring 的输入，测试目标是 hashring 自身的
// 合并/投递语义，真实 etcd 的投递时序不可控会让"最后一次更新"这一断言变得 flaky。
func TestHashring_AsyncConsumerConvergesToLatest(t *testing.T) {
	me := &mockNodeEntry{registerKey: "me", grpcAddr: "localhost:8080", createTs: 1000}
	discovery := newMockNodeDiscovery([]provider.NodeEntryI{me})

	hr, err := New(context.Background(), discovery, me)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	defer hr.Stop()

	const rounds = 200
	// 消费者：持续排空 updateChan，记录最近一次看到的 ring；收到 stop 信号后退出
	// （GetUpdateRing 通道不会被 hashring 关闭，故必须显式停止，避免 goroutine 泄漏）。
	var (
		mu       sync.Mutex
		lastSeen HashringI
	)
	stop := make(chan struct{})
	consumerDone := make(chan struct{})
	go func() {
		defer close(consumerDone)
		ch := hr.GetUpdateRing()
		for {
			select {
			case r := <-ch:
				mu.Lock()
				lastSeen = r
				mu.Unlock()
			case <-stop:
				return
			}
		}
	}()

	// 生产者：发送 rounds 次更新，第 i 轮的节点集含唯一节点 nodeI（createTs=2000+i）。
	for i := range rounds {
		key := "node" + strconv.Itoa(i)
		discovery.SendUpdate([]provider.NodeEntryI{
			&mockNodeEntry{registerKey: key, grpcAddr: "localhost:9" + strconv.Itoa(i), createTs: int64(2000 + i)},
		})
	}

	// 关键断言：消费者最终收敛到的 ring 必须包含最后一次更新的节点（用 HostExist
	// 按 registerKey+createTs 精确校验成员，而非路由——路由结果不保证 key 命中同名节点），
	// 且不得包含更早的节点（证明拿到的是最新态而非过期/撕裂的中间态）。
	lastKey := "node" + strconv.Itoa(rounds-1)
	lastTs := int64(2000 + rounds - 1)
	prevKey := "node" + strconv.Itoa(rounds-2)
	prevTs := int64(2000 + rounds - 2)
	deadline := time.Now().Add(3 * time.Second)
	converged := false
	for !converged && time.Now().Before(deadline) {
		mu.Lock()
		seen := lastSeen
		mu.Unlock()
		if seen != nil && seen.HostExist(lastKey, lastTs) && !seen.HostExist(prevKey, prevTs) {
			converged = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// 停止消费者并等待其退出（无泄漏）。
	close(stop)
	<-consumerDone

	if !converged {
		mu.Lock()
		var got string
		if lastSeen != nil {
			got = lastSeen.String()
		}
		mu.Unlock()
		t.Fatalf("consumer did not converge to latest ring; last seen hosts = %q, want to contain %q and not %q", got, lastKey, prevKey)
	}
}

// TestHashring_WatchNeverBlocksUnderBurst 验证 watch 会持续从 discovery.updates 排空，
// 即使没有人消费 updateChan。关键设计：discovery.updates 缓冲设为 1，SendUpdate 是阻塞
// 发送——若 watch 没有把 updates 排空到 doLast，第 2 条之后的 SendUpdate 就会永久阻塞、
// 测试超时。发送远多于任何 buffer 的更新且全部限时返回，才证明 watch 确实在排空 updates。
func TestHashring_WatchNeverBlocksUnderBurst(t *testing.T) {
	me := &mockNodeEntry{registerKey: "me", grpcAddr: "localhost:8080", createTs: 1000}
	// updates 缓冲=1：唯一能让 500 次阻塞 SendUpdate 全部返回的方式，就是 watch 持续排空它。
	discovery := &mockNodeDiscovery{
		hosts:   []provider.NodeEntryI{me},
		updates: make(chan []provider.NodeEntryI, 1),
	}

	hr, err := New(context.Background(), discovery, me)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	defer hr.Stop()

	// 故意不消费 updateChan（cap=1，很快被 doLast worker 的阻塞发送占满）。
	// 若 watch 因此停止排空 updates，SendUpdate 将阻塞。
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := range 500 {
			discovery.SendUpdate([]provider.NodeEntryI{
				&mockNodeEntry{registerKey: "n" + strconv.Itoa(i), grpcAddr: "x", createTs: int64(i)},
			})
		}
	}()

	select {
	case <-done:
		// 500 次阻塞发送（updates 仅 cap 1）全部返回 ⇒ watch 一直在排空 updates，未被回压。
	case <-time.After(3 * time.Second):
		t.Fatal("SendUpdate burst blocked: watch stopped draining discovery.updates (back-pressured by updateChan send)")
	}
}

// TestHashring_StopUnblocksBlockedSend 复现 codex review 指出的泄漏场景：
// updateChan 满 + 一条更新阻塞在 doLast worker 的发送上时，仅调用 Stop()
// （不取消父 context）也必须让 watch 与阻塞的 doLast worker 都退出，不泄漏 goroutine。
//
// 断言方式：以 New() 之前的 goroutine 基线为准，Stop() 后必须回落到基线（硬失败）。
// 若 doLast worker 仍卡在阻塞发送、或 watch 未退出，计数将高于基线并触发 t.Fatal。
func TestHashring_StopUnblocksBlockedSend(t *testing.T) {
	me := &mockNodeEntry{registerKey: "me", grpcAddr: "localhost:8080", createTs: 1000}
	hosts := []provider.NodeEntryI{
		&mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8081", createTs: 1001},
	}
	discovery := newMockNodeDiscovery(hosts)

	baseline := runtime.NumGoroutine()

	// 关键：用不会被取消的 context，确保退出只能来自 Stop()。
	hr, err := New(context.Background(), discovery, me)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	// 不消费初始 ring：buffer(cap=1) 被初始 ring 占满。
	// 发一条更新 → doLast worker 计算新 ring 后阻塞在 updateChan 发送上。
	discovery.SendUpdate([]provider.NodeEntryI{
		&mockNodeEntry{registerKey: "node2", grpcAddr: "localhost:8082", createTs: 1002},
	})
	// 等待 doLast worker 确实进入阻塞发送：确认它已消费掉 updates 里的那条更新。
	waitUntil(t, time.Second, func() bool {
		return len(discovery.updates) == 0
	})

	// 仅 Stop（不取消父 ctx）应当解除 watch 循环与阻塞的 doLast 发送。
	hr.Stop()

	// 硬断言：goroutine 计数必须回落到 New() 之前的基线（watch + doLast worker 均退出）。
	if !eventually(2*time.Second, func() bool {
		return runtime.NumGoroutine() <= baseline
	}) {
		t.Fatalf("goroutines did not return to baseline after Stop(): baseline=%d now=%d (watch/doLast leaked)",
			baseline, runtime.NumGoroutine())
	}
}

// waitUntil 轮询 cond 直到为真或超时（超时即失败）。
func waitUntil(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	if !eventually(timeout, cond) {
		t.Fatalf("condition not met within %v", timeout)
	}
}

// eventually 轮询 cond 直到为真或超时，返回是否满足。
func eventually(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return cond()
}

// TestHashring_GetUpdateRing 测试获取更新通道
func TestHashring_GetUpdateRing(t *testing.T) {
	me := &mockNodeEntry{registerKey: "me", grpcAddr: "localhost:8080", createTs: 1000}
	discovery := newMockNodeDiscovery(nil)

	ctx := t.Context()

	hr, err := New(ctx, discovery, me)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	defer hr.Stop()

	ch := hr.GetUpdateRing()
	if ch == nil {
		t.Error("GetUpdateRing() returned nil")
	}
}

// TestHashring_Stop 测试停止监听
func TestHashring_Stop(t *testing.T) {
	me := &mockNodeEntry{registerKey: "me", grpcAddr: "localhost:8080", createTs: 1000}
	discovery := newMockNodeDiscovery(nil)

	ctx := t.Context()

	hr, err := New(ctx, discovery, me)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	hr.Stop()

	discovery.mu.Lock()
	stopped := discovery.stopped
	discovery.mu.Unlock()

	if !stopped {
		t.Error("discovery.Stop() was not called")
	}
}

// TestHashring_ContextCancel 测试上下文取消
func TestHashring_ContextCancel(t *testing.T) {
	me := &mockNodeEntry{registerKey: "me", grpcAddr: "localhost:8080", createTs: 1000}
	discovery := newMockNodeDiscovery(nil)

	ctx, cancel := context.WithCancel(context.Background())

	hr, err := New(ctx, discovery, me)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	// 消费初始 ring
	<-hr.GetUpdateRing()

	// 取消上下文
	cancel()

	// watch goroutine 应该退出
	time.Sleep(50 * time.Millisecond)

	// 发送更新不应该导致 panic 或阻塞
	discovery.mu.Lock()
	if !discovery.stopped {
		select {
		case discovery.updates <- nil:
		default:
		}
	}
	discovery.mu.Unlock()
}

// =============================================================================
// NewFakeRing 测试
// =============================================================================

// TestFakeRing_GetMyHost 测试本节点
func TestFakeRing_GetMyHost(t *testing.T) {
	me := &mockNodeEntry{registerKey: "me", grpcAddr: "localhost:8080", createTs: 1000}
	r := NewFakeRing(me)

	got := r.GetMyHost()
	if got == nil {
		t.Fatal("GetMyHost() returned nil")
	}
	if got.RegisterKey() != "me" {
		t.Errorf("GetMyHost().RegisterKey() = %s, want me", got.RegisterKey())
	}
}

// TestFakeRing_GetHostByKey 测试路由
func TestFakeRing_GetHostByKey(t *testing.T) {
	me := &mockNodeEntry{registerKey: "me", grpcAddr: "localhost:8080", createTs: 1000}
	r := NewFakeRing(me)

	// FakeRing 的哈希环是空的，应该返回空字符串
	host := r.GetHostByKey("any-key")
	if host != "" {
		t.Errorf("GetHostByKey() = %s, want empty", host)
	}
}

// TestFakeRing_HostExist 测试节点存在
func TestFakeRing_HostExist(t *testing.T) {
	me := &mockNodeEntry{registerKey: "me", grpcAddr: "localhost:8080", createTs: 1000}
	r := NewFakeRing(me)

	// FakeRing 没有 hostMap，所以返回 false
	// 注意：FakeRing 的实现可能需要调整以包含 me
	if r.HostExist("any", 1000) {
		t.Error("FakeRing.HostExist() should return false")
	}
}

// TestFakeRing_IsSuddenDeath 测试突然死亡
func TestFakeRing_IsSuddenDeath(t *testing.T) {
	me := &mockNodeEntry{registerKey: "me", grpcAddr: "localhost:8080", createTs: 1000}
	r := NewFakeRing(me)

	// FakeRing 没有突然死亡记录
	if r.IsSuddenDeath("any") {
		t.Error("FakeRing.IsSuddenDeath() should return false")
	}
}

// =============================================================================
// 场景测试
// =============================================================================

// TestScenario_ScaleUp 测试节点扩容
func TestScenario_ScaleUp(t *testing.T) {
	me := &mockNodeEntry{registerKey: "me", grpcAddr: "localhost:8080", createTs: 1000}
	initialHosts := []provider.NodeEntryI{
		&mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8081", createTs: 1001},
		&mockNodeEntry{registerKey: "node2", grpcAddr: "localhost:8082", createTs: 1002},
		&mockNodeEntry{registerKey: "node3", grpcAddr: "localhost:8083", createTs: 1003},
	}

	r1 := newRing(me, initialHosts, nil)

	// 记录初始映射
	initial := make(map[string]string)
	total := 1000
	for i := range total {
		key := "key-" + string(rune(i))
		initial[key] = r1.GetHostByKey(key)
	}

	// 添加新节点
	expandedHosts := append(initialHosts, &mockNodeEntry{registerKey: "node4", grpcAddr: "localhost:8084", createTs: 1004})
	r2 := newRing(me, expandedHosts, r1)

	// 统计迁移
	migrated := 0
	for key, oldHost := range initial {
		newHost := r2.GetHostByKey(key)
		if newHost != oldHost {
			migrated++
		}
	}

	// 验证迁移率合理（约 20-30%）
	migrationRate := float64(migrated) / float64(total)
	if migrationRate < 0.10 || migrationRate > 0.40 {
		t.Errorf("migration rate = %.2f, expected 0.10-0.40", migrationRate)
	}
}

// TestScenario_ScaleDownNormal 测试正常缩容
func TestScenario_ScaleDownNormal(t *testing.T) {
	me := &mockNodeEntry{registerKey: "me", grpcAddr: "localhost:8080", createTs: 1000}
	initialHosts := []provider.NodeEntryI{
		&mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8081", createTs: 1001},
		&mockNodeEntry{registerKey: "node2", grpcAddr: "localhost:8082", createTs: 1002, migrating: true}, // 设置迁移状态
	}

	r1 := newRing(me, initialHosts, nil)

	// 迁移节点离开
	remainingHosts := []provider.NodeEntryI{
		&mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8081", createTs: 1001},
	}
	r2 := newRing(me, remainingHosts, r1)

	// 不应该触发突然死亡保护
	if r2.IsSuddenDeath("node2") {
		t.Error("migrating node should not trigger sudden death")
	}
}

// TestScenario_NodeSuddenDeath 测试节点故障
func TestScenario_NodeSuddenDeath(t *testing.T) {
	me := &mockNodeEntry{registerKey: "me", grpcAddr: "localhost:8080", createTs: 1000}
	initialHosts := []provider.NodeEntryI{
		&mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8081", createTs: 1001},
		&mockNodeEntry{registerKey: "node2", grpcAddr: "localhost:8082", createTs: 1002}, // 未设置迁移状态
	}

	r1 := newRing(me, initialHosts, nil)

	// 节点突然消失
	remainingHosts := []provider.NodeEntryI{
		&mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8081", createTs: 1001},
	}
	r2 := newRing(me, remainingHosts, r1)

	// 应该触发突然死亡保护
	if !r2.IsSuddenDeath("node2") {
		t.Error("sudden death should be triggered")
	}
}

// TestScenario_Consistency 测试一致性
func TestScenario_Consistency(t *testing.T) {
	me := &mockNodeEntry{registerKey: "me", grpcAddr: "localhost:8080", createTs: 1000}
	hosts := []provider.NodeEntryI{
		&mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8081", createTs: 1001},
		&mockNodeEntry{registerKey: "node2", grpcAddr: "localhost:8082", createTs: 1002},
	}

	// 创建两个相同配置的 ring
	r1 := newRing(me, hosts, nil)
	r2 := newRing(me, hosts, nil)

	// 相同的 key 应该路由到相同的节点
	for i := range 100 {
		key := "test-key-" + string(rune(i))
		h1 := r1.GetHostByKey(key)
		h2 := r2.GetHostByKey(key)
		if h1 != h2 {
			t.Errorf("key %s: got different hosts %s vs %s", key, h1, h2)
		}
	}
}
