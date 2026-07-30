package balancer

import (
	"errors"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/balancer"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/resolver"
)

// mockClientConn 模拟 gRPC ClientConn
type mockClientConn struct {
	balancer.ClientConn
	mu          sync.Mutex
	subConns    map[string]*mockSubConn
	lastPicker  balancer.Picker
	lastState   connectivity.State
	updateCount int
}

func newMockClientConn() *mockClientConn {
	return &mockClientConn{
		subConns: make(map[string]*mockSubConn),
	}
}

func (m *mockClientConn) NewSubConn(addrs []resolver.Address, opts balancer.NewSubConnOptions) (balancer.SubConn, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	sc := &mockSubConn{}
	if len(addrs) > 0 {
		m.subConns[addrs[0].Addr] = sc
	}
	return sc, nil
}

func (m *mockClientConn) RemoveSubConn(sc balancer.SubConn) {}

func (m *mockClientConn) UpdateState(state balancer.State) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastPicker = state.Picker
	m.lastState = state.ConnectivityState
	m.updateCount++
}

func (m *mockClientConn) ResolveNow(resolver.ResolveNowOptions) {}

func (m *mockClientConn) Target() string { return "test-target" }

// mockPickerBuilder 模拟 PickerBuilder
type mockPickerBuilder struct {
	buildCount int
	closed     bool
}

func (m *mockPickerBuilder) Build(info PickerBuildInfo) balancer.Picker {
	m.buildCount++
	return &mockPicker{scs: info.SCs}
}

func (m *mockPickerBuilder) Close() {
	m.closed = true
}

// mockPickerBuilderInit 模拟 PickerBuilderInit
type mockPickerBuilderInit struct {
	pb *mockPickerBuilder
}

func (m *mockPickerBuilderInit) Init() PickerBuilder {
	m.pb = &mockPickerBuilder{}
	return m.pb
}

// mockPicker 模拟 Picker
type mockPicker struct {
	scs map[balancer.SubConn]SubConnInfo
}

func (m *mockPicker) Pick(info balancer.PickInfo) (balancer.PickResult, error) {
	for sc := range m.scs {
		return balancer.PickResult{SubConn: sc}, nil
	}
	return balancer.PickResult{}, ErrNoValidConn
}

// TestXBalancerBuild 测试 Builder 创建 Balancer
func TestXBalancerBuild(t *testing.T) {
	pbi := &mockPickerBuilderInit{}
	builder := NewBalancerBuilder("test-balancer", pbi, Config{})

	if builder.Name() != "test-balancer" {
		t.Errorf("Name() = %s, want test-balancer", builder.Name())
	}

	cc := newMockClientConn()
	bal := builder.Build(cc, balancer.BuildOptions{})

	if bal == nil {
		t.Fatal("Build() returned nil")
	}

	xbal, ok := bal.(*xBalancer)
	if !ok {
		t.Fatal("Build() did not return *xBalancer")
	}
	if xbal.cc != cc {
		t.Error("xBalancer.cc not set correctly")
	}
}

// TestUpdateClientConnState_NewAddr 测试新地址添加
func TestUpdateClientConnState_NewAddr(t *testing.T) {
	pbi := &mockPickerBuilderInit{}
	builder := NewBalancerBuilder("test", pbi, Config{})
	cc := newMockClientConn()
	bal := builder.Build(cc, balancer.BuildOptions{}).(*xBalancer)

	node := &mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8080"}
	addrs := []resolver.Address{
		{
			Addr:               "localhost:8080",
			BalancerAttributes: NewAttributeHost(node),
		},
	}

	err := bal.UpdateClientConnState(balancer.ClientConnState{
		ResolverState: resolver.State{Addresses: addrs},
	})
	if err != nil {
		t.Errorf("UpdateClientConnState() error = %v", err)
	}

	// 验证创建了 SubConn
	cc.mu.Lock()
	defer cc.mu.Unlock()
	if len(cc.subConns) != 1 {
		t.Errorf("subConns count = %d, want 1", len(cc.subConns))
	}
}

// TestUpdateClientConnState_UpdateAttr 测试属性更新不重建连接
func TestUpdateClientConnState_UpdateAttr(t *testing.T) {
	pbi := &mockPickerBuilderInit{}
	builder := NewBalancerBuilder("test", pbi, Config{})
	cc := newMockClientConn()
	bal := builder.Build(cc, balancer.BuildOptions{}).(*xBalancer)

	node1 := &mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8080"}
	addrs := []resolver.Address{
		{
			Addr:               "localhost:8080",
			BalancerAttributes: NewAttributeHost(node1),
		},
	}

	// 第一次更新
	err := bal.UpdateClientConnState(balancer.ClientConnState{
		ResolverState: resolver.State{Addresses: addrs},
	})
	if err != nil {
		t.Errorf("first UpdateClientConnState() error = %v", err)
	}

	cc.mu.Lock()
	initialCount := len(cc.subConns)
	cc.mu.Unlock()

	// 更新属性（同一地址，不同属性）
	node2 := &mockNodeEntry{registerKey: "node1-updated", grpcAddr: "localhost:8080"}
	addrs2 := []resolver.Address{
		{
			Addr:               "localhost:8080",
			BalancerAttributes: NewAttributeHost(node2),
		},
	}

	err = bal.UpdateClientConnState(balancer.ClientConnState{
		ResolverState: resolver.State{Addresses: addrs2},
	})
	if err != nil {
		t.Errorf("second UpdateClientConnState() error = %v", err)
	}

	// 验证没有创建新连接
	cc.mu.Lock()
	newCount := len(cc.subConns)
	cc.mu.Unlock()

	if newCount != initialCount {
		t.Errorf("subConns count changed from %d to %d, should not change", initialCount, newCount)
	}
}

// TestUpdateClientConnState_RemoveAddr 测试移除地址
func TestUpdateClientConnState_RemoveAddr(t *testing.T) {
	pbi := &mockPickerBuilderInit{}
	builder := NewBalancerBuilder("test", pbi, Config{})
	cc := newMockClientConn()
	bal := builder.Build(cc, balancer.BuildOptions{}).(*xBalancer)

	node1 := &mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8080"}
	node2 := &mockNodeEntry{registerKey: "node2", grpcAddr: "localhost:8081"}
	addrs := []resolver.Address{
		{Addr: "localhost:8080", BalancerAttributes: NewAttributeHost(node1)},
		{Addr: "localhost:8081", BalancerAttributes: NewAttributeHost(node2)},
	}

	// 添加两个地址
	err := bal.UpdateClientConnState(balancer.ClientConnState{
		ResolverState: resolver.State{Addresses: addrs},
	})
	if err != nil {
		t.Errorf("first UpdateClientConnState() error = %v", err)
	}

	// 移除一个地址
	addrs2 := []resolver.Address{
		{Addr: "localhost:8080", BalancerAttributes: NewAttributeHost(node1)},
	}

	err = bal.UpdateClientConnState(balancer.ClientConnState{
		ResolverState: resolver.State{Addresses: addrs2},
	})
	if err != nil {
		t.Errorf("second UpdateClientConnState() error = %v", err)
	}
}

// TestUpdateClientConnState_Empty 测试空地址
func TestUpdateClientConnState_Empty(t *testing.T) {
	pbi := &mockPickerBuilderInit{}
	builder := NewBalancerBuilder("test", pbi, Config{})
	cc := newMockClientConn()
	bal := builder.Build(cc, balancer.BuildOptions{}).(*xBalancer)

	err := bal.UpdateClientConnState(balancer.ClientConnState{
		ResolverState: resolver.State{Addresses: []resolver.Address{}},
	})

	if !errors.Is(err, balancer.ErrBadResolverState) {
		t.Errorf("UpdateClientConnState() error = %v, want ErrBadResolverState", err)
	}
}

// TestUpdateSubConnState_Ready 测试连接就绪
func TestUpdateSubConnState_Ready(t *testing.T) {
	pbi := &mockPickerBuilderInit{}
	builder := NewBalancerBuilder("test", pbi, Config{})
	cc := newMockClientConn()
	bal := builder.Build(cc, balancer.BuildOptions{}).(*xBalancer)

	// 添加地址
	node := &mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8080"}
	addrs := []resolver.Address{
		{Addr: "localhost:8080", BalancerAttributes: NewAttributeHost(node)},
	}
	_ = bal.UpdateClientConnState(balancer.ClientConnState{
		ResolverState: resolver.State{Addresses: addrs},
	})

	// 获取 SubConn
	cc.mu.Lock()
	var sc balancer.SubConn
	for _, s := range cc.subConns {
		sc = s
		break
	}
	cc.mu.Unlock()

	// 更新状态为 Ready
	bal.UpdateSubConnState(sc, balancer.SubConnState{
		ConnectivityState: connectivity.Ready,
	})

	// 等待 VipLast 处理
	time.Sleep(50 * time.Millisecond)

	// 验证状态更新
	if bal.scStates[sc] != connectivity.Ready {
		t.Errorf("scStates[sc] = %v, want Ready", bal.scStates[sc])
	}
}

// TestUpdateSubConnState_Failure 测试连接失败
func TestUpdateSubConnState_Failure(t *testing.T) {
	pbi := &mockPickerBuilderInit{}
	builder := NewBalancerBuilder("test", pbi, Config{})
	cc := newMockClientConn()
	bal := builder.Build(cc, balancer.BuildOptions{}).(*xBalancer)

	// 添加地址
	node := &mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8080"}
	addrs := []resolver.Address{
		{Addr: "localhost:8080", BalancerAttributes: NewAttributeHost(node)},
	}
	_ = bal.UpdateClientConnState(balancer.ClientConnState{
		ResolverState: resolver.State{Addresses: addrs},
	})

	cc.mu.Lock()
	var sc balancer.SubConn
	for _, s := range cc.subConns {
		sc = s
		break
	}
	cc.mu.Unlock()

	// 更新状态为 TransientFailure
	testErr := errors.New("connection failed")
	bal.UpdateSubConnState(sc, balancer.SubConnState{
		ConnectivityState: connectivity.TransientFailure,
		ConnectionError:   testErr,
	})

	// 验证状态更新
	if bal.scStates[sc] != connectivity.TransientFailure {
		t.Errorf("scStates[sc] = %v, want TransientFailure", bal.scStates[sc])
	}
	if !errors.Is(bal.connErr, testErr) {
		t.Errorf("connErr = %v, want %v", bal.connErr, testErr)
	}
}

// TestUpdateSubConnState_Shutdown 测试连接关闭
func TestUpdateSubConnState_Shutdown(t *testing.T) {
	pbi := &mockPickerBuilderInit{}
	builder := NewBalancerBuilder("test", pbi, Config{})
	cc := newMockClientConn()
	bal := builder.Build(cc, balancer.BuildOptions{}).(*xBalancer)

	// 添加地址
	node := &mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8080"}
	addrs := []resolver.Address{
		{Addr: "localhost:8080", BalancerAttributes: NewAttributeHost(node)},
	}
	_ = bal.UpdateClientConnState(balancer.ClientConnState{
		ResolverState: resolver.State{Addresses: addrs},
	})

	cc.mu.Lock()
	var sc balancer.SubConn
	for _, s := range cc.subConns {
		sc = s
		break
	}
	cc.mu.Unlock()

	// 更新状态为 Shutdown
	bal.UpdateSubConnState(sc, balancer.SubConnState{
		ConnectivityState: connectivity.Shutdown,
	})

	// 验证从 scStates 中移除
	if _, ok := bal.scStates[sc]; ok {
		t.Error("sc should be removed from scStates after Shutdown")
	}
}

// TestRegeneratePicker_Callback 测试回调执行
func TestRegeneratePicker_Callback(t *testing.T) {
	pbi := &mockPickerBuilderInit{}
	builder := NewBalancerBuilder("test", pbi, Config{})
	cc := newMockClientConn()
	bal := builder.Build(cc, balancer.BuildOptions{}).(*xBalancer)

	var mu sync.Mutex
	called := false
	cb := func() {
		mu.Lock()
		called = true
		mu.Unlock()
	}

	node := &mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8080"}
	addrs := []resolver.Address{
		{Addr: "localhost:8080", BalancerAttributes: NewAttributeHost(node)},
	}

	_ = bal.UpdateClientConnState(balancer.ClientConnState{
		ResolverState: resolver.State{
			Addresses:  addrs,
			Attributes: NewCbAttributes(cb),
		},
	})

	// 等待 VipLast 处理
	time.Sleep(50 * time.Millisecond)

	mu.Lock()
	wasCalled := called
	mu.Unlock()

	if !wasCalled {
		t.Error("callback was not executed")
	}
}

// TestResolverError 测试 Resolver 错误
func TestResolverError(t *testing.T) {
	pbi := &mockPickerBuilderInit{}
	builder := NewBalancerBuilder("test", pbi, Config{})
	cc := newMockClientConn()
	bal := builder.Build(cc, balancer.BuildOptions{}).(*xBalancer)

	testErr := errors.New("resolver error")
	bal.ResolverError(testErr)

	if !errors.Is(bal.resolverErr, testErr) {
		t.Errorf("resolverErr = %v, want %v", bal.resolverErr, testErr)
	}
}

// TestClose 测试关闭
func TestClose(t *testing.T) {
	pbi := &mockPickerBuilderInit{}
	builder := NewBalancerBuilder("test", pbi, Config{})
	cc := newMockClientConn()
	bal := builder.Build(cc, balancer.BuildOptions{}).(*xBalancer)

	// 添加地址以初始化 pickerBuilder
	node := &mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8080"}
	addrs := []resolver.Address{
		{Addr: "localhost:8080", BalancerAttributes: NewAttributeHost(node)},
	}
	_ = bal.UpdateClientConnState(balancer.ClientConnState{
		ResolverState: resolver.State{Addresses: addrs},
	})

	// 关闭 balancer
	bal.Close()

	if !pbi.pb.closed {
		t.Error("pickerBuilder.Close() was not called")
	}
}

// TestSetState 测试状态计算
func TestSetState(t *testing.T) {
	pbi := &mockPickerBuilderInit{}
	builder := NewBalancerBuilder("test", pbi, Config{})
	cc := newMockClientConn()
	bal := builder.Build(cc, balancer.BuildOptions{}).(*xBalancer)

	sc1 := &mockSubConn{}
	sc2 := &mockSubConn{}

	// 所有连接都是 TransientFailure
	bal.scStates[sc1] = connectivity.TransientFailure
	bal.scStates[sc2] = connectivity.TransientFailure
	state := bal.setState()
	if state != connectivity.TransientFailure {
		t.Errorf("setState() = %v, want TransientFailure", state)
	}

	// 有一个是 Ready
	bal.scStates[sc1] = connectivity.Ready
	state = bal.setState()
	if state != connectivity.Ready {
		t.Errorf("setState() = %v, want Ready", state)
	}

	// 有一个是 Idle
	bal.scStates[sc1] = connectivity.Idle
	bal.scStates[sc2] = connectivity.TransientFailure
	state = bal.setState()
	if state != connectivity.Ready {
		t.Errorf("setState() with Idle = %v, want Ready", state)
	}
}

// TestMergeError 测试错误合并
func TestMergeError(t *testing.T) {
	pbi := &mockPickerBuilderInit{}
	builder := NewBalancerBuilder("test", pbi, Config{})
	cc := newMockClientConn()
	bal := builder.Build(cc, balancer.BuildOptions{}).(*xBalancer)

	// 只有 resolver error
	bal.resolverErr = errors.New("resolver error")
	err := bal.mergeError()
	if err == nil || err.Error() != "last resolver error: resolver error" {
		t.Errorf("mergeError() = %v", err)
	}

	// 只有 conn error
	bal.resolverErr = nil
	bal.connErr = errors.New("conn error")
	err = bal.mergeError()
	if err == nil || err.Error() != "last connection error: conn error" {
		t.Errorf("mergeError() = %v", err)
	}

	// 两者都有
	bal.resolverErr = errors.New("resolver error")
	bal.connErr = errors.New("conn error")
	err = bal.mergeError()
	if err == nil {
		t.Error("mergeError() returned nil")
	}
}

// TestExitIdle 测试 ExitIdle 不 panic
func TestExitIdle(t *testing.T) {
	pbi := &mockPickerBuilderInit{}
	builder := NewBalancerBuilder("test", pbi, Config{})
	cc := newMockClientConn()
	bal := builder.Build(cc, balancer.BuildOptions{}).(*xBalancer)

	// 确保不 panic
	bal.ExitIdle()
}

// TestXSubConn 测试 xSubConn 结构
func TestXSubConn(t *testing.T) {
	sc := &mockSubConn{}
	node := &mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8080"}
	attr := NewAttributeHost(node)

	xsc := &xSubConn{
		SubConn:            sc,
		BalancerAttributes: attr,
	}

	if xsc.SubConn != sc {
		t.Errorf("xSubConn.SubConn = %v, want %v", xsc.SubConn, sc)
	}

	host := GetAttributeHost(xsc.BalancerAttributes)
	if host == nil || host.RegisterKey() != "node1" {
		t.Errorf("xSubConn.BalancerAttributes host = %v", host)
	}
}
