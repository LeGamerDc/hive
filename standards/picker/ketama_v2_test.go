package picker

import (
	"fmt"
	"testing"

	"github.com/legamerdc/hive/hashring"
	"google.golang.org/grpc/connectivity"
)

type v2WeightedPickerNode struct {
	*testNode
	weight uint32
}

func (n *v2WeightedPickerNode) HashWeight() uint32 { return n.weight }

func TestKetamaV2TopologyReuse(t *testing.T) {
	builder := &ketamaPickerBuilder{}
	a := &v2WeightedPickerNode{&testNode{key: "a"}, 1}
	b := &v2WeightedPickerNode{&testNode{key: "b"}, 3}
	oldInfo, _ := pickerBuildInfo(readyEntry(a), readyEntry(b))
	before := builder.Build(oldInfo).(*ketamaPicker)
	newInfo, _ := pickerBuildInfo(testPickerEntry{host: a, state: connectivity.TransientFailure}, testPickerEntry{host: b, state: connectivity.TransientFailure})
	after := builder.Build(newInfo).(*ketamaPicker)
	if !before.ring.SharesTopology(after.ring) {
		t.Fatal("SubConn state update rebuilt unchanged topology")
	}
	expected := hashring.NewWeightedConsistentHash(map[string]any{"a": "a", "b": "b"}, map[string]uint32{"a": 1, "b": 3}, hashring.DefaultReplicas)
	for i := range 1000 {
		key := fmt.Sprint(i)
		old := before.ring.PickByKey(key).(*pickerHostConn)
		next := after.ring.PickByKey(key).(*pickerHostConn)
		if old == next || old.host.RegisterKey() != next.host.RegisterKey() || old.conn.state != connectivity.Ready || next.conn.state != connectivity.TransientFailure {
			t.Fatal("connection snapshots not isolated")
		}
		if next.host.RegisterKey() != expected.PickByKey(key) {
			t.Fatalf("weighted client routing mismatch: %s", key)
		}
	}
	weightedInfo, _ := pickerBuildInfo(readyEntry(a), readyEntry(&v2WeightedPickerNode{&testNode{key: "b"}, 4}))
	weighted := builder.Build(weightedInfo).(*ketamaPicker)
	if after.ring.SharesTopology(weighted.ring) {
		t.Fatal("weight update reused stale topology")
	}
	migratingInfo, _ := pickerBuildInfo(readyEntry(a), readyEntry(&v2WeightedPickerNode{&testNode{key: "b", migrating: true}, 4}))
	migrating := builder.Build(migratingInfo).(*ketamaPicker)
	if weighted.ring.SharesTopology(migrating.ring) || migrating.ring.PickByKey("any").(*pickerHostConn).host.RegisterKey() != "a" {
		t.Fatal("migration retained excluded topology member")
	}
}
