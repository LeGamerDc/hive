package node

import (
	"testing"

	"github.com/legamerdc/hive/provider"
)

func TestHashWeightSurvivesDiscoveryAndClone(t *testing.T) {
	n := New("node-a", "127.0.0.1:8080")
	n.Weight = 4
	decoded, err := Unmarshal([]byte(n.RegisterValue()))
	if err != nil {
		t.Fatal(err)
	}
	clone := decoded.Clone().(*Node)
	if provider.NodeWeight(decoded) != 4 || provider.NodeWeight(clone) != 4 {
		t.Fatal("capacity weight lost across discovery or clone")
	}
	clone.Weight = 9
	if decoded.Weight != 4 {
		t.Fatal("clone did not isolate weight")
	}
	legacy, err := Unmarshal([]byte(`{"key":"legacy","addr":"127.0.0.1:8080"}`))
	if err != nil || provider.NodeWeight(legacy) != 1 {
		t.Fatal("missing weight must default to one")
	}
}
