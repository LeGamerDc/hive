package balancer

import (
	"errors"
	"testing"

	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/provider"
	"google.golang.org/grpc/balancer"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/resolver"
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

// mockSubConn 模拟 gRPC SubConn
type mockSubConn struct {
	balancer.SubConn
	connected bool
}

func (m *mockSubConn) Connect() {
	m.connected = true
}

func (m *mockSubConn) UpdateAddresses([]resolver.Address) {}
func (m *mockSubConn) GetOrBuildProducer(builder balancer.ProducerBuilder) (p balancer.Producer, close func()) {
	return nil, nil
}
func (m *mockSubConn) Shutdown() {}

// TestNewAttributeHost 测试属性创建
func TestNewAttributeHost(t *testing.T) {
	node := &mockNodeEntry{
		registerKey: "node1",
		grpcAddr:    "localhost:8080",
		createTs:    1000,
	}

	attr := NewAttributeHost(node)
	if attr == nil {
		t.Fatal("NewAttributeHost returned nil")
	}

	// 验证属性正确存储
	got := GetAttributeHost(attr)
	if got == nil {
		t.Fatal("GetAttributeHost returned nil")
	}
	if got.RegisterKey() != "node1" {
		t.Errorf("RegisterKey = %s, want node1", got.RegisterKey())
	}
}

// TestGetAttributeHost 测试属性读取
func TestGetAttributeHost(t *testing.T) {
	node := &mockNodeEntry{
		registerKey: "node2",
		grpcAddr:    "localhost:8081",
		createTs:    2000,
	}

	attr := NewAttributeHost(node)
	got := GetAttributeHost(attr)

	if got == nil {
		t.Fatal("GetAttributeHost returned nil")
	}
	if got.RegisterKey() != "node2" {
		t.Errorf("RegisterKey = %s, want node2", got.RegisterKey())
	}
	if got.GrpcAddr() != "localhost:8081" {
		t.Errorf("GrpcAddr = %s, want localhost:8081", got.GrpcAddr())
	}
}

// TestGetAttributeHostNil 测试 nil 安全
func TestGetAttributeHostNil(t *testing.T) {
	got := GetAttributeHost(nil)
	if got != nil {
		t.Errorf("GetAttributeHost(nil) = %v, want nil", got)
	}
}

// TestNewNodeAttributes 测试 alias 函数
func TestNewNodeAttributes(t *testing.T) {
	node := &mockNodeEntry{
		registerKey: "node3",
		grpcAddr:    "localhost:8082",
	}

	attr := NewNodeAttributes(node)
	got := GetAttributeHost(attr)

	if got == nil {
		t.Fatal("GetAttributeHost returned nil")
	}
	if got.RegisterKey() != "node3" {
		t.Errorf("RegisterKey = %s, want node3", got.RegisterKey())
	}
}

// TestConnStatePickResult_Ready 测试 Ready 状态
func TestConnStatePickResult_Ready(t *testing.T) {
	sc := &mockSubConn{}
	cs := &connState{
		conn:  sc,
		state: connectivity.Ready,
	}

	result, err := cs.pickResult()
	if err != nil {
		t.Errorf("pickResult() error = %v, want nil", err)
	}
	if result.SubConn != sc {
		t.Errorf("pickResult() SubConn = %v, want %v", result.SubConn, sc)
	}
}

// TestConnStatePickResult_Idle 测试 Idle 状态
func TestConnStatePickResult_Idle(t *testing.T) {
	sc := &mockSubConn{}
	cs := &connState{
		conn:  sc,
		state: connectivity.Idle,
	}

	result, err := cs.pickResult()
	if !errors.Is(err, ErrRetry) {
		t.Errorf("pickResult() error = %v, want ErrRetry", err)
	}
	if !core.IsRetryableError(err) {
		t.Errorf("pickResult() error = %v, want Hive retry detail", err)
	}
	if result.SubConn != nil {
		t.Errorf("pickResult() SubConn = %v, want nil", result.SubConn)
	}
	if !sc.connected {
		t.Error("Connect() was not called")
	}
}

// TestConnStatePickResult_Connecting 测试 Connecting 状态
func TestConnStatePickResult_Connecting(t *testing.T) {
	sc := &mockSubConn{}
	cs := &connState{
		conn:  sc,
		state: connectivity.Connecting,
	}

	result, err := cs.pickResult()
	if !errors.Is(err, ErrRetry) {
		t.Errorf("pickResult() error = %v, want ErrRetry", err)
	}
	if result.SubConn != nil {
		t.Errorf("pickResult() SubConn = %v, want nil", result.SubConn)
	}
	// Connect() should not be called for Connecting state
	if sc.connected {
		t.Error("Connect() should not be called for Connecting state")
	}
}

// TestConnStatePickResult_TransientFailure 测试 TransientFailure 状态
func TestConnStatePickResult_TransientFailure(t *testing.T) {
	sc := &mockSubConn{}
	cs := &connState{
		conn:  sc,
		state: connectivity.TransientFailure,
	}

	result, err := cs.pickResult()
	if !errors.Is(err, ErrRetry) {
		t.Errorf("pickResult() error = %v, want ErrRetry", err)
	}
	if result.SubConn != nil {
		t.Errorf("pickResult() SubConn = %v, want nil", result.SubConn)
	}
}

// TestNewCbAttributes 测试回调属性创建
func TestNewCbAttributes(t *testing.T) {
	called := false
	cb := func() {
		called = true
	}

	attr := NewCbAttributes(cb)
	if attr == nil {
		t.Fatal("NewCbAttributes returned nil")
	}

	// 提取并执行回调
	f, ok := takeCb(attr)
	if !ok {
		t.Fatal("takeCb returned ok=false")
	}
	if f == nil {
		t.Fatal("takeCb returned nil function")
	}

	f()
	if !called {
		t.Error("callback was not executed")
	}
}

// TestNewCallbackAttributes 测试 alias 函数
func TestNewCallbackAttributes(t *testing.T) {
	called := false
	cb := func() {
		called = true
	}

	attr := NewCallbackAttributes(cb)
	f, ok := takeCb(attr)
	if !ok {
		t.Fatal("takeCb returned ok=false")
	}
	f()
	if !called {
		t.Error("callback was not executed")
	}
}

// TestTakeCb_Nil 测试 nil 安全
func TestTakeCb_Nil(t *testing.T) {
	f, ok := takeCb(nil)
	if ok {
		t.Errorf("takeCb(nil) ok = true, want false")
	}
	if f != nil {
		t.Error("takeCb(nil) f is not nil, want nil")
	}
}

// TestTakeCb_WrongType 测试类型断言
func TestTakeCb_WrongType(t *testing.T) {
	// 创建一个带有不同类型值的属性
	attr := NewAttributeHost(&mockNodeEntry{})

	f, ok := takeCb(attr)
	if ok {
		t.Error("takeCb with wrong type should return ok=false")
	}
	if f != nil {
		t.Error("takeCb with wrong type returned non-nil, want nil")
	}
}

// TestHostConn 测试 hostConn 结构体
func TestHostConn(t *testing.T) {
	node := &mockNodeEntry{
		registerKey: "node1",
		grpcAddr:    "localhost:8080",
	}
	sc := &mockSubConn{}
	cs := &connState{
		conn:  sc,
		state: connectivity.Ready,
	}

	hc := &hostConn{
		host: node,
		conn: cs,
	}

	if hc.host.RegisterKey() != "node1" {
		t.Errorf("host.RegisterKey() = %s, want node1", hc.host.RegisterKey())
	}
	if hc.conn.state != connectivity.Ready {
		t.Errorf("conn.state = %v, want Ready", hc.conn.state)
	}
}

// TestPickerBuildInfo 测试 PickerBuildInfo 结构体
func TestPickerBuildInfo(t *testing.T) {
	sc := &mockSubConn{}
	info := PickerBuildInfo{
		SCs: map[balancer.SubConn]SubConnInfo{
			sc: {
				State: connectivity.Ready,
			},
		},
	}

	if len(info.SCs) != 1 {
		t.Errorf("SCs len = %d, want 1", len(info.SCs))
	}
	if info.SCs[sc].State != connectivity.Ready {
		t.Errorf("State = %v, want Ready", info.SCs[sc].State)
	}
}

// TestStatefulKetamaName 测试常量
func TestStatefulKetamaName(t *testing.T) {
	if StatefulKetamaName != "x_stateful_ketama" {
		t.Errorf("StatefulKetamaName = %s, want stateful_ketama", StatefulKetamaName)
	}
}
