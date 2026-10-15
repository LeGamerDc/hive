package provider_test

import (
	"testing"

	"github.com/legamerdc/hive/provider"
)

type weightlessNode struct{ provider.NodeEntryI }
type optionalWeightNode struct {
	provider.NodeEntryI
	weight uint32
}

func (n optionalWeightNode) HashWeight() uint32 { return n.weight }

func TestNodeWeightNormalization(t *testing.T) {
	for _, tc := range []struct {
		node provider.NodeEntryI
		want uint32
	}{{nil, 1}, {weightlessNode{}, 1}, {optionalWeightNode{weight: 0}, 1}, {optionalWeightNode{weight: 7}, 7}} {
		if got := provider.NodeWeight(tc.node); got != tc.want {
			t.Errorf("NodeWeight(%T)=%d, want %d", tc.node, got, tc.want)
		}
	}
}
