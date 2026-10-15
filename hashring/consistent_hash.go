package hashring

import (
	"time"

	"github.com/cespare/xxhash/v2"
	genericring "github.com/legamerdc/hive/algo/container/hashring"
	"github.com/legamerdc/hive/logger"
	"go.uber.org/zap"
)

// Salt identifies the historical FNV protocol. Current rings use explicit
// versioned domain separation; changing this legacy constant has no effect.
// Deprecated: use Algorithm to identify the current routing protocol.
const Salt = "lg*@10ums"

const DefaultReplicas = genericring.DefaultReplicas
const Algorithm = genericring.Algorithm

type Diagnostics = genericring.Diagnostics
type NodeStats = genericring.NodeStats

// ConsistentHash is the framework's immutable weighted ring. All framework
// routing paths share the generic implementation and configuration.
type ConsistentHash struct{ ring *genericring.Ring[any] }

// DefaultHashS returns a raw xxHash64 digest. Ring operations additionally
// apply domain separation; this helper alone is not the vnode protocol.
func DefaultHashS(data string) uint64 { return xxhash.Sum64String(data) }

// NewConsistentHash creates an equal-weight ring. Nonpositive replicas panic.
func NewConsistentHash(dataMap map[string]any, replicas int) *ConsistentHash {
	return NewWeightedConsistentHash(dataMap, nil, replicas)
}

// NewWeightedConsistentHash creates a weighted ring. Missing weights mean one;
// explicit zero, unknown names and overflowing point counts panic.
func NewWeightedConsistentHash(dataMap map[string]any, weights map[string]uint32, replicas int) *ConsistentHash {
	start := time.Now()
	r := genericring.New(dataMap, genericring.WithReplicas(replicas), genericring.WithWeights(weights))
	duration := time.Since(start)
	d := r.Diagnostics()
	logger.Info("hashring built",
		zap.String("algorithm", d.Algorithm),
		zap.String("fingerprint", d.Fingerprint),
		zap.Int("nodes", d.Nodes),
		zap.Int("replicas", d.Replicas),
		zap.Int("requested_points", d.RequestedPoints),
		zap.Int("points", d.Points),
		zap.Int("collisions", d.Collisions),
		zap.Int("point_bytes", d.PointBytes),
		zap.Duration("duration", duration),
	)
	return &ConsistentHash{ring: r}
}

func (ch *ConsistentHash) PickByKey(key string) any {
	if ch == nil {
		return nil
	}
	v, _ := ch.ring.Get(key)
	return v
}

// Len returns the actual virtual node count, preserving the framework API.
func (ch *ConsistentHash) Len() int {
	if ch == nil {
		return 0
	}
	return ch.ring.VirtualNodes()
}

// Rebind refreshes values when identities and normalized weights are unchanged.
// It never mutates this snapshot or retains a supplied map.
func (ch *ConsistentHash) Rebind(dataMap map[string]any, weights map[string]uint32) (*ConsistentHash, bool) {
	if ch == nil || !ch.ring.MatchesWeights(weights) {
		return nil, false
	}
	r, ok := ch.ring.Rebind(dataMap)
	if !ok {
		return nil, false
	}
	return &ConsistentHash{ring: r}, true
}

func (ch *ConsistentHash) Diagnostics() Diagnostics {
	if ch == nil {
		return Diagnostics{}
	}
	return ch.ring.Diagnostics()
}

func (ch *ConsistentHash) SharesTopology(other *ConsistentHash) bool {
	return ch != nil && other != nil && ch.ring.SharesTopology(other.ring)
}
