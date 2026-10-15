package hashring

import (
	"testing"

	"github.com/legamerdc/hive/provider"
)

type weightedSnapshotNode struct {
	*mockNodeEntry
	weight uint32
}

func (n *weightedSnapshotNode) HashWeight() uint32 { return n.weight }

func TestNewRingV2TopologyReuseAndWeights(t *testing.T) {
	firstA := &weightedSnapshotNode{&mockNodeEntry{registerKey: "a", createTs: 1}, 1}
	firstB := &weightedSnapshotNode{&mockNodeEntry{registerKey: "b", createTs: 1}, 2}
	before := newRing(nil, []provider.NodeEntryI{firstA, firstB}, nil)
	nextA := &weightedSnapshotNode{&mockNodeEntry{registerKey: "a", createTs: 2}, 1}
	nextB := &weightedSnapshotNode{&mockNodeEntry{registerKey: "b", createTs: 2}, 2}
	after := newRing(nil, []provider.NodeEntryI{nextB, nextA}, before)
	if !before.hashr.SharesTopology(after.hashr) {
		t.Fatal("metadata update rebuilt unchanged ring topology")
	}
	for _, key := range []string{"one", "two", "three", "four", "five"} {
		old := before.hashr.PickByKey(key).(provider.NodeEntryI)
		current := after.hashr.PickByKey(key).(provider.NodeEntryI)
		if old.RegisterKey() != current.RegisterKey() || old.CreateTimestamp() != 1 || current.CreateTimestamp() != 2 {
			t.Fatal("rebind mutated snapshot or retained old node value")
		}
	}
	weightedB := &weightedSnapshotNode{&mockNodeEntry{registerKey: "b", createTs: 3}, 4}
	weighted := newRing(nil, []provider.NodeEntryI{nextA, weightedB}, after)
	if weighted.hashr.SharesTopology(after.hashr) {
		t.Fatal("weight change reused stale topology")
	}
	for _, node := range weighted.hashr.Diagnostics().Owners {
		if node.Key == "b" && node.Points != 4*DefaultReplicas {
			t.Errorf("weight not applied: %+v", node)
		}
	}
	migratingB := &weightedSnapshotNode{&mockNodeEntry{registerKey: "b", createTs: 3, migrating: true}, 4}
	migrating := newRing(nil, []provider.NodeEntryI{nextA, migratingB}, weighted)
	if migrating.hashr.SharesTopology(weighted.hashr) || migrating.GetHostByKey("any") != "a" {
		t.Fatal("migration did not remove member from topology")
	}
}

func TestNewRingV2LocalMigrationOverridesStaleDiscovery(t *testing.T) {
	stale := &mockNodeEntry{registerKey: "me", createTs: 1}
	me := &mockNodeEntry{registerKey: "me", createTs: 1, migrating: true}
	peer := &mockNodeEntry{registerKey: "peer", createTs: 2}
	r := newRing(me, []provider.NodeEntryI{stale, peer}, nil)
	if r.hostMap["me"] != me {
		t.Fatal("local snapshot must override stale discovery metadata")
	}
	if r.hashr.Diagnostics().Nodes != 1 || r.GetHostByKey("any") != "peer" {
		t.Fatal("locally migrating node was still included in hash ring")
	}
	isolated := newRing(me, []provider.NodeEntryI{stale}, r)
	if isolated.GetHostByKey("any") != "" || isolated.hashr.Len() != 0 {
		t.Fatal("migrating sole local node must produce an empty ring")
	}
}
