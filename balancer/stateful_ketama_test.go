package balancer

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/legamerdc/hive/algo/cache/lru"
	scontext "github.com/legamerdc/hive/context"
	"google.golang.org/grpc/balancer"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/resolver"
)

type mockNodeEntryWithID struct {
	*mockNodeEntry
	id string
}

func (m *mockNodeEntryWithID) ID() string { return m.id }

// TestStatefulKetamaPickerBuilderInit_Init 测试初始化
func TestStatefulKetamaPickerBuilderInit_Init(t *testing.T) {
	init := &statefulKetamaPickerBuilderInit{}
	pb := init.Init()
	if pb == nil {
		t.Fatal("Init() returned nil")
	}

	skpb, ok := pb.(*statefulKetamaPickerBuilder)
	if !ok {
		t.Fatal("Init() did not return *statefulKetamaPickerBuilder")
	}
	if skpb.pickerCache == nil {
		t.Error("pickerCache is nil")
	}

	// 清理
	skpb.Close()
}

// TestStatefulKetamaPickerBuilder_Build 测试 Build
func TestStatefulKetamaPickerBuilder_Build(t *testing.T) {
	init := &statefulKetamaPickerBuilderInit{}
	pb := init.Init().(*statefulKetamaPickerBuilder)
	defer pb.Close()

	// 空 SCs
	picker := pb.Build(PickerBuildInfo{SCs: map[balancer.SubConn]SubConnInfo{}})
	_, err := picker.Pick(balancer.PickInfo{})
	if err == nil {
		t.Error("empty picker should return error")
	}

	// 有节点
	sc := &mockSubConn{}
	node := &mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8080"}
	scs := map[balancer.SubConn]SubConnInfo{
		sc: {
			Address: resolver.Address{
				Addr:               "localhost:8080",
				BalancerAttributes: NewAttributeHost(node),
			},
			State: connectivity.Ready,
		},
	}

	picker = pb.Build(PickerBuildInfo{SCs: scs})
	if picker == nil {
		t.Fatal("Build() returned nil")
	}
}

// TestPick_ByRouteKey 测试路由键选择
func TestPick_ByRouteKey(t *testing.T) {
	init := &statefulKetamaPickerBuilderInit{}
	pb := init.Init().(*statefulKetamaPickerBuilder)
	defer pb.Close()

	sc1 := &mockSubConn{}
	sc2 := &mockSubConn{}
	node1 := &mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8080"}
	node2 := &mockNodeEntry{registerKey: "node2", grpcAddr: "localhost:8081"}

	scs := map[balancer.SubConn]SubConnInfo{
		sc1: {
			Address: resolver.Address{
				Addr:               "localhost:8080",
				BalancerAttributes: NewAttributeHost(node1),
			},
			State: connectivity.Ready,
		},
		sc2: {
			Address: resolver.Address{
				Addr:               "localhost:8081",
				BalancerAttributes: NewAttributeHost(node2),
			},
			State: connectivity.Ready,
		},
	}

	picker := pb.Build(PickerBuildInfo{SCs: scs}).(*statefulKetamaPicker)

	// 使用路由键
	ctx := scontext.WithObjectKey(context.Background(), "test-route-key")
	result, err := picker.Pick(balancer.PickInfo{Ctx: ctx})
	if err != nil {
		t.Errorf("Pick() error = %v", err)
	}
	if result.SubConn == nil {
		t.Error("Pick() returned nil SubConn")
	}

	// 相同的路由键应该返回相同的节点
	result2, err := picker.Pick(balancer.PickInfo{Ctx: ctx})
	if err != nil {
		t.Errorf("second Pick() error = %v", err)
	}
	if result2.SubConn != result.SubConn {
		t.Error("same route key should return same node")
	}
}

// TestPick_ByHostIDFallbackToRegisterKey 测试旧节点按 RegisterKey 指定 Host
func TestPick_ByHostIDFallbackToRegisterKey(t *testing.T) {
	init := &statefulKetamaPickerBuilderInit{}
	pb := init.Init().(*statefulKetamaPickerBuilder)
	defer pb.Close()

	sc1 := &mockSubConn{}
	sc2 := &mockSubConn{}
	node1 := &mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8080"}
	node2 := &mockNodeEntry{registerKey: "node2", grpcAddr: "localhost:8081"}

	scs := map[balancer.SubConn]SubConnInfo{
		sc1: {
			Address: resolver.Address{
				Addr:               "localhost:8080",
				BalancerAttributes: NewAttributeHost(node1),
			},
			State: connectivity.Ready,
		},
		sc2: {
			Address: resolver.Address{
				Addr:               "localhost:8081",
				BalancerAttributes: NewAttributeHost(node2),
			},
			State: connectivity.Ready,
		},
	}

	picker := pb.Build(PickerBuildInfo{SCs: scs}).(*statefulKetamaPicker)

	// 指定 host
	ctx := scontext.WithHostID(context.Background(), "node2")
	result, err := picker.Pick(balancer.PickInfo{Ctx: ctx})
	if err != nil {
		t.Errorf("Pick() error = %v", err)
	}
	if result.SubConn != sc2 {
		t.Error("Pick() did not return the specified host")
	}
}

// TestPick_ByNodeID 测试实现 NodeIDI 的节点优先按 ID 指定 Host
func TestPick_ByNodeID(t *testing.T) {
	init := &statefulKetamaPickerBuilderInit{}
	pb := init.Init().(*statefulKetamaPickerBuilder)
	defer pb.Close()

	sc1 := &mockSubConn{}
	sc2 := &mockSubConn{}
	node1 := &mockNodeEntryWithID{
		mockNodeEntry: &mockNodeEntry{registerKey: "register-1", grpcAddr: "localhost:8080"},
		id:            "host-1",
	}
	node2 := &mockNodeEntryWithID{
		mockNodeEntry: &mockNodeEntry{registerKey: "register-2", grpcAddr: "localhost:8081"},
		id:            "host-2",
	}

	scs := map[balancer.SubConn]SubConnInfo{
		sc1: {
			Address: resolver.Address{
				Addr:               "localhost:8080",
				BalancerAttributes: NewAttributeHost(node1),
			},
			State: connectivity.Ready,
		},
		sc2: {
			Address: resolver.Address{
				Addr:               "localhost:8081",
				BalancerAttributes: NewAttributeHost(node2),
			},
			State: connectivity.Ready,
		},
	}

	picker := pb.Build(PickerBuildInfo{SCs: scs}).(*statefulKetamaPicker)
	if picker.hostIDs["host-2"].conn.conn != sc2 {
		t.Fatal("hostIDs is not keyed by NodeIDI.ID()")
	}
	if picker.hostMap["register-2"].conn.conn != sc2 {
		t.Fatal("hostMap is not keyed by RegisterKey()")
	}
	result, err := picker.Pick(balancer.PickInfo{
		Ctx: scontext.WithHostID(context.Background(), "host-2"),
	})
	if err != nil {
		t.Fatalf("Pick() error = %v", err)
	}
	if result.SubConn != sc2 {
		t.Fatal("Pick() did not use NodeIDI.ID()")
	}

	_, err = picker.Pick(balancer.PickInfo{
		Ctx: scontext.WithHostID(context.Background(), "register-2"),
	})
	if err == nil {
		t.Fatal("Pick() unexpectedly used RegisterKey for a NodeIDI host")
	}
}

// TestPick_HostNotExist 测试 Host 不存在
func TestPick_HostNotExist(t *testing.T) {
	init := &statefulKetamaPickerBuilderInit{}
	pb := init.Init().(*statefulKetamaPickerBuilder)
	defer pb.Close()

	sc := &mockSubConn{}
	node := &mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8080"}

	scs := map[balancer.SubConn]SubConnInfo{
		sc: {
			Address: resolver.Address{
				Addr:               "localhost:8080",
				BalancerAttributes: NewAttributeHost(node),
			},
			State: connectivity.Ready,
		},
	}

	picker := pb.Build(PickerBuildInfo{SCs: scs}).(*statefulKetamaPicker)

	// 指定不存在的 host
	ctx := scontext.WithHostID(context.Background(), "nonexistent")
	_, err := picker.Pick(balancer.PickInfo{Ctx: ctx})
	if err == nil {
		t.Error("Pick() should return error for nonexistent host")
	}
}

// TestPick_NoRouteKey 测试无路由键
func TestPick_NoRouteKey(t *testing.T) {
	init := &statefulKetamaPickerBuilderInit{}
	pb := init.Init().(*statefulKetamaPickerBuilder)
	defer pb.Close()

	sc := &mockSubConn{}
	node := &mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8080"}

	scs := map[balancer.SubConn]SubConnInfo{
		sc: {
			Address: resolver.Address{
				Addr:               "localhost:8080",
				BalancerAttributes: NewAttributeHost(node),
			},
			State: connectivity.Ready,
		},
	}

	picker := pb.Build(PickerBuildInfo{SCs: scs}).(*statefulKetamaPicker)

	// 没有路由键
	ctx := context.Background()
	_, err := picker.Pick(balancer.PickInfo{Ctx: ctx})
	if !errors.Is(err, ErrNoBalanceKey) {
		t.Errorf("Pick() error = %v, want ErrNoBalanceKey", err)
	}
}

// TestPick_CacheHit 测试缓存命中
func TestPick_CacheHit(t *testing.T) {
	init := &statefulKetamaPickerBuilderInit{}
	pb := init.Init().(*statefulKetamaPickerBuilder)
	defer pb.Close()

	sc1 := &mockSubConn{}
	sc2 := &mockSubConn{}
	node1 := &mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8080"}
	node2 := &mockNodeEntry{registerKey: "node2", grpcAddr: "localhost:8081"}

	scs := map[balancer.SubConn]SubConnInfo{
		sc1: {
			Address: resolver.Address{
				Addr:               "localhost:8080",
				BalancerAttributes: NewAttributeHost(node1),
			},
			State: connectivity.Ready,
		},
		sc2: {
			Address: resolver.Address{
				Addr:               "localhost:8081",
				BalancerAttributes: NewAttributeHost(node2),
			},
			State: connectivity.Ready,
		},
	}

	picker := pb.Build(PickerBuildInfo{SCs: scs}).(*statefulKetamaPicker)

	objectKey := "test-object-key"
	ctx := scontext.WithObjectKey(context.Background(), objectKey)

	// 第一次 pick
	result1, err := picker.Pick(balancer.PickInfo{Ctx: ctx})
	if err != nil {
		t.Fatalf("first Pick() error = %v", err)
	}

	// 第二次 pick 应该使用缓存
	result2, err := picker.Pick(balancer.PickInfo{Ctx: ctx})
	if err != nil {
		t.Fatalf("second Pick() error = %v", err)
	}

	if result1.SubConn != result2.SubConn {
		t.Error("cache should return same result")
	}
}

// TestPick_RetryBypassCache 测试重试绕过缓存
func TestPick_RetryBypassCache(t *testing.T) {
	init := &statefulKetamaPickerBuilderInit{}
	pb := init.Init().(*statefulKetamaPickerBuilder)
	defer pb.Close()

	sc := &mockSubConn{}
	node := &mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8080"}

	scs := map[balancer.SubConn]SubConnInfo{
		sc: {
			Address: resolver.Address{
				Addr:               "localhost:8080",
				BalancerAttributes: NewAttributeHost(node),
			},
			State: connectivity.Ready,
		},
	}

	picker := pb.Build(PickerBuildInfo{SCs: scs}).(*statefulKetamaPicker)

	objectKey := "test-object-key"
	ctx := scontext.WithObjectKey(context.Background(), objectKey)

	// 第一次 pick
	_, err := picker.Pick(balancer.PickInfo{Ctx: ctx})
	if err != nil {
		t.Fatalf("first Pick() error = %v", err)
	}

	// 手动修改缓存中的值为不存在的节点
	pb.pickerCache.Add(objectKey, "nonexistent-node")

	// 非重试请求会使用缓存中的错误值，但由于节点不存在会 fallback 到哈希
	ctx2 := scontext.WithObjectKey(context.Background(), objectKey)
	_, err = picker.Pick(balancer.PickInfo{Ctx: ctx2})
	// 这里不应该出错，因为缓存的节点不存在会走哈希
	if err != nil {
		t.Errorf("Pick() with invalid cache error = %v", err)
	}

	// 重试请求绕过缓存
	ctx3 := scontext.WithRetry(scontext.WithObjectKey(context.Background(), objectKey))
	_, err = picker.Pick(balancer.PickInfo{Ctx: ctx3})
	if err != nil {
		t.Errorf("retry Pick() error = %v", err)
	}
}

// TestPick_MigratingNode 测试迁移节点
func TestPick_MigratingNode(t *testing.T) {
	init := &statefulKetamaPickerBuilderInit{}
	pb := init.Init().(*statefulKetamaPickerBuilder)
	defer pb.Close()

	sc1 := &mockSubConn{}
	sc2 := &mockSubConn{}
	node1 := &mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8080", migrating: true}
	node2 := &mockNodeEntry{registerKey: "node2", grpcAddr: "localhost:8081", migrating: false}

	scs := map[balancer.SubConn]SubConnInfo{
		sc1: {
			Address: resolver.Address{
				Addr:               "localhost:8080",
				BalancerAttributes: NewAttributeHost(node1),
			},
			State: connectivity.Ready,
		},
		sc2: {
			Address: resolver.Address{
				Addr:               "localhost:8081",
				BalancerAttributes: NewAttributeHost(node2),
			},
			State: connectivity.Ready,
		},
	}

	picker := pb.Build(PickerBuildInfo{SCs: scs}).(*statefulKetamaPicker)

	// 显式 hostID 也不能访问迁移节点。
	_, err := picker.Pick(balancer.PickInfo{
		Ctx: scontext.WithHostID(context.Background(), node1.RegisterKey()),
	})
	if err == nil {
		t.Fatal("migrating node should not be picked by host ID")
	}

	// 多次 pick，迁移节点不应该被选中
	for i := range 100 {
		ctx := scontext.WithObjectKey(context.Background(), "key-"+string(rune(i)))
		result, err := picker.Pick(balancer.PickInfo{Ctx: ctx})
		if err != nil {
			continue
		}
		if result.SubConn == sc1 {
			t.Error("migrating node should not be picked")
		}
	}
}

// TestPick_IdleConnect 测试 Idle 连接
func TestPick_IdleConnect(t *testing.T) {
	init := &statefulKetamaPickerBuilderInit{}
	pb := init.Init().(*statefulKetamaPickerBuilder)
	defer pb.Close()

	sc := &mockSubConn{}
	node := &mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8080"}

	scs := map[balancer.SubConn]SubConnInfo{
		sc: {
			Address: resolver.Address{
				Addr:               "localhost:8080",
				BalancerAttributes: NewAttributeHost(node),
			},
			State: connectivity.Idle,
		},
	}

	picker := pb.Build(PickerBuildInfo{SCs: scs}).(*statefulKetamaPicker)

	ctx := scontext.WithObjectKey(context.Background(), "test-key")
	_, err := picker.Pick(balancer.PickInfo{Ctx: ctx})
	if !errors.Is(err, ErrRetry) {
		t.Errorf("Pick() error = %v, want ErrRetry", err)
	}
	if !sc.connected {
		t.Error("Connect() was not called")
	}
}

// TestPick_EmptyRing 测试空环
func TestPick_EmptyRing(t *testing.T) {
	init := &statefulKetamaPickerBuilderInit{}
	pb := init.Init().(*statefulKetamaPickerBuilder)
	defer pb.Close()

	// 所有节点都是 migrating
	sc := &mockSubConn{}
	node := &mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8080", migrating: true}

	scs := map[balancer.SubConn]SubConnInfo{
		sc: {
			Address: resolver.Address{
				Addr:               "localhost:8080",
				BalancerAttributes: NewAttributeHost(node),
			},
			State: connectivity.Ready,
		},
	}

	picker := pb.Build(PickerBuildInfo{SCs: scs}).(*statefulKetamaPicker)

	ctx := scontext.WithObjectKey(context.Background(), "test-key")
	_, err := picker.Pick(balancer.PickInfo{Ctx: ctx})
	if !errors.Is(err, ErrNoValidConn) {
		t.Errorf("Pick() error = %v, want ErrNoValidConn", err)
	}
}

// TestPick_WithDifferentRouteAndObjectKey 测试不同的 routeKey 和 objectKey
func TestPick_WithDifferentRouteAndObjectKey(t *testing.T) {
	init := &statefulKetamaPickerBuilderInit{}
	pb := init.Init().(*statefulKetamaPickerBuilder)
	defer pb.Close()

	sc := &mockSubConn{}
	node := &mockNodeEntry{registerKey: "node1", grpcAddr: "localhost:8080"}

	scs := map[balancer.SubConn]SubConnInfo{
		sc: {
			Address: resolver.Address{
				Addr:               "localhost:8080",
				BalancerAttributes: NewAttributeHost(node),
			},
			State: connectivity.Ready,
		},
	}

	picker := pb.Build(PickerBuildInfo{SCs: scs}).(*statefulKetamaPicker)

	// 使用不同的 routeKey 和 objectKey
	ctx := scontext.WithRouteAndObjectKey(context.Background(), "route-key", "object-key")
	result, err := picker.Pick(balancer.PickInfo{Ctx: ctx})
	if err != nil {
		t.Errorf("Pick() error = %v", err)
	}
	if result.SubConn != sc {
		t.Error("Pick() returned wrong SubConn")
	}

	// 验证缓存使用 objectKey
	host, ok := pb.pickerCache.Get("object-key")
	if !ok {
		t.Error("cache should contain object-key")
	}
	if host != "node1" {
		t.Errorf("cached host = %s, want node1", host)
	}
}

// TestCache_Add 测试缓存添加
func TestCache_Add(t *testing.T) {
	c := &Cache{lru: lru.New[string, *hostCacheEntry](), stopCh: make(chan struct{})}

	c.Add("key1", "host1")
	host, ok := c.Get("key1")
	if !ok {
		t.Error("Get() returned ok=false")
	}
	if host != "host1" {
		t.Errorf("Get() = %s, want host1", host)
	}
}

// TestCache_Get 测试缓存获取
func TestCache_Get(t *testing.T) {
	c := &Cache{lru: lru.New[string, *hostCacheEntry](), stopCh: make(chan struct{})}

	// 获取不存在的 key
	_, ok := c.Get("nonexistent")
	if ok {
		t.Error("Get() returned ok=true for nonexistent key")
	}

	// 添加后获取
	c.Add("key1", "host1")
	host, ok := c.Get("key1")
	if !ok {
		t.Error("Get() returned ok=false")
	}
	if host != "host1" {
		t.Errorf("Get() = %s, want host1", host)
	}
}

// TestCache_GetRefreshTimestamp 测试 Get 命中会刷新 ts
func TestCache_GetRefreshTimestamp(t *testing.T) {
	c := &Cache{lru: lru.New[string, *hostCacheEntry](), stopCh: make(chan struct{})}

	c.Add("key1", "host1")
	v1, ok := c.lru.Get("key1")
	if !ok {
		t.Fatal("key1 should exist after Add")
	}
	ts1 := v1.ts.Load()

	time.Sleep(2 * time.Millisecond)

	host, ok := c.Get("key1")
	if !ok || host != "host1" {
		t.Fatalf("Get() = (%s, %v), want (host1, true)", host, ok)
	}

	v2, ok := c.lru.Get("key1")
	if !ok {
		t.Fatal("key1 should still exist after Get")
	}
	ts2 := v2.ts.Load()
	if ts2 <= ts1 {
		t.Fatalf("ts should be refreshed on Get, before=%d after=%d", ts1, ts2)
	}
}

// TestCache_Delete 测试缓存删除
func TestCache_Delete(t *testing.T) {
	c := &Cache{lru: lru.New[string, *hostCacheEntry](), stopCh: make(chan struct{})}

	c.Add("key1", "host1")
	c.Delete("key1")

	_, ok := c.Get("key1")
	if ok {
		t.Error("Get() returned ok=true after Delete")
	}
}

// TestCache_Concurrency 测试并发安全
func TestCache_Concurrency(t *testing.T) {
	c := &Cache{lru: lru.New[string, *hostCacheEntry](), stopCh: make(chan struct{})}

	var wg sync.WaitGroup
	for i := range 100 {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			key := "key" + string(rune(n%10))
			c.Add(key, "host")
			c.Get(key)
			if n%3 == 0 {
				c.Delete(key)
			}
		}(i)
	}
	wg.Wait()
}

// TestCache_StartStop 测试缓存启动和停止
func TestCache_StartStop(t *testing.T) {
	c := &Cache{lru: lru.New[string, *hostCacheEntry](), stopCh: make(chan struct{})}

	// 在 goroutine 中启动
	go c.Start()

	// 等待一小段时间确保 goroutine 启动
	time.Sleep(10 * time.Millisecond)

	// 停止
	c.Stop()

	// 再次调用 Stop 不应该 panic
	c.Stop()
}

// TestPickerBuilderClose 测试关闭清理
func TestPickerBuilderClose(t *testing.T) {
	init := &statefulKetamaPickerBuilderInit{}
	pb := init.Init().(*statefulKetamaPickerBuilder)

	// 关闭应该停止后台 goroutine
	pb.Close()

	// 再次关闭不应该 panic
	pb.Close()
}

// TestPick_NilBalancerAttributes 测试没有 BalancerAttributes 的节点
func TestPick_NilBalancerAttributes(t *testing.T) {
	init := &statefulKetamaPickerBuilderInit{}
	pb := init.Init().(*statefulKetamaPickerBuilder)
	defer pb.Close()

	sc := &mockSubConn{}
	scs := map[balancer.SubConn]SubConnInfo{
		sc: {
			Address: resolver.Address{
				Addr:               "localhost:8080",
				BalancerAttributes: nil, // 没有属性
			},
			State: connectivity.Ready,
		},
	}

	picker := pb.Build(PickerBuildInfo{SCs: scs}).(*statefulKetamaPicker)

	ctx := scontext.WithObjectKey(context.Background(), "test-key")
	_, err := picker.Pick(balancer.PickInfo{Ctx: ctx})
	// 没有有效节点，应该返回错误
	if !errors.Is(err, ErrNoValidConn) {
		t.Errorf("Pick() error = %v, want ErrNoValidConn", err)
	}
}
