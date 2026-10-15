package balancer

import (
	"fmt"
	"testing"

	"github.com/legamerdc/hive/hashring"
	"github.com/legamerdc/hive/provider"
	grpcbalancer "google.golang.org/grpc/balancer"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/resolver"
)

type v2WeightedNode struct {
	*mockNodeEntry
	weight uint32
}

func (n *v2WeightedNode) HashWeight() uint32 { return n.weight }

func v2BuildInfo(nodes []provider.NodeEntryI, state connectivity.State) PickerBuildInfo {
	info := PickerBuildInfo{SCs: make(map[grpcbalancer.SubConn]SubConnInfo, len(nodes))}
	for _, node := range nodes {
		info.SCs[&mockSubConn{}] = SubConnInfo{Address: resolver.Address{Addr: node.GrpcAddr(), BalancerAttributes: NewAttributeHost(node)}, State: state}
	}
	return info
}

func TestStatefulKetamaV2TopologyReuse(t *testing.T) {
	builder := (&statefulKetamaPickerBuilderInit{}).Init().(*statefulKetamaPickerBuilder)
	defer builder.Close()
	nodes := []provider.NodeEntryI{&v2WeightedNode{&mockNodeEntry{registerKey: "a", grpcAddr: "a"}, 1}, &v2WeightedNode{&mockNodeEntry{registerKey: "b", grpcAddr: "b"}, 3}}
	before := builder.Build(v2BuildInfo(nodes, connectivity.Ready)).(*statefulKetamaPicker)
	after := builder.Build(v2BuildInfo(nodes, connectivity.TransientFailure)).(*statefulKetamaPicker)
	if !before.ch.SharesTopology(after.ch) {
		t.Fatal("SubConn state update rebuilt unchanged topology")
	}
	for i := range 1000 {
		key := fmt.Sprint(i)
		old := before.ch.PickByKey(key).(*hostConn)
		next := after.ch.PickByKey(key).(*hostConn)
		if old == next || old.host.RegisterKey() != next.host.RegisterKey() || old.conn.state != connectivity.Ready || next.conn.state != connectivity.TransientFailure {
			t.Fatal("connection snapshots not isolated")
		}
	}
	expected := hashring.NewWeightedConsistentHash(map[string]any{"a": "a", "b": "b"}, map[string]uint32{"a": 1, "b": 3}, hashring.DefaultReplicas)
	for i := range 1000 {
		key := fmt.Sprint(i)
		if got := after.ch.PickByKey(key).(*hostConn).host.RegisterKey(); got != expected.PickByKey(key) {
			t.Fatalf("weighted client routing mismatch: %s", key)
		}
	}
	nodes[1] = &v2WeightedNode{&mockNodeEntry{registerKey: "b", grpcAddr: "b"}, 4}
	weighted := builder.Build(v2BuildInfo(nodes, connectivity.Ready)).(*statefulKetamaPicker)
	if after.ch.SharesTopology(weighted.ch) {
		t.Fatal("weight change reused stale topology")
	}
	nodes[1] = &v2WeightedNode{&mockNodeEntry{registerKey: "b", grpcAddr: "b", migrating: true}, 4}
	migrating := builder.Build(v2BuildInfo(nodes, connectivity.Ready)).(*statefulKetamaPicker)
	if weighted.ch.SharesTopology(migrating.ch) || migrating.ch.PickByKey("any").(*hostConn).host.RegisterKey() != "a" {
		t.Fatal("migration retained excluded topology member")
	}
}

func BenchmarkKetamaV2PickerStateRebuild(b *testing.B) {
	builder := (&statefulKetamaPickerBuilderInit{}).Init().(*statefulKetamaPickerBuilder)
	defer builder.Close()
	nodes := make([]provider.NodeEntryI, 100)
	for i := range nodes {
		key := fmt.Sprintf("node-%d", i)
		nodes[i] = &mockNodeEntry{registerKey: key, grpcAddr: key}
	}
	info := v2BuildInfo(nodes, connectivity.Ready)
	builder.Build(info)
	b.ReportAllocs()
	for b.Loop() {
		builder.Build(info)
	}
}
