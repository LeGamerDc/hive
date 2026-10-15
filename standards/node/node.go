// Package node provides a standard implementation of NodeEntryI.
package node

import (
	"encoding/json"
	"sync/atomic"
	"time"

	"github.com/legamerdc/hive/provider"
)

// Node implements provider.NodeEntryI
type Node struct {
	Key       string `json:"key"`
	Addr      string `json:"addr"`
	Migrating int32  `json:"migrating"` // 0 = not migrating, 1 = migrating
	Timestamp int64  `json:"timestamp"`
	// Weight is relative ring capacity; zero defaults to one. Treat it as
	// immutable after publishing, and update discovery with a new node snapshot.
	Weight uint32 `json:"weight,omitempty"`
}

// New creates a new Node
func New(key, addr string) *Node {
	return &Node{
		Key:       key,
		Addr:      addr,
		Timestamp: time.Now().Unix(),
	}
}

// RegisterKey implements provider.NodeEntryI
func (n *Node) RegisterKey() string {
	return n.Key
}

// HashWeight implements provider.NodeWeightI.
func (n *Node) HashWeight() uint32 {
	if n.Weight == 0 {
		return 1
	}
	return n.Weight
}

// RegisterValue implements provider.NodeEntryI
// Returns the JSON serialized node info
func (n *Node) RegisterValue() string {
	data, err := n.Marshal()
	if err != nil {
		return ""
	}
	return string(data)
}

// GrpcAddr implements provider.NodeEntryI
func (n *Node) GrpcAddr() string {
	return n.Addr
}

// IsMigrating implements provider.NodeEntryI
func (n *Node) IsMigrating() bool {
	return atomic.LoadInt32(&n.Migrating) == 1
}

// SetMigrating implements provider.NodeEntryI
func (n *Node) SetMigrating() {
	atomic.StoreInt32(&n.Migrating, 1)
}

// CreateTimestamp implements provider.NodeEntryI
func (n *Node) CreateTimestamp() int64 {
	return n.Timestamp
}

// Clone implements provider.NodeEntryI
func (n *Node) Clone() provider.NodeEntryI {
	return &Node{
		Key:       n.Key,
		Addr:      n.Addr,
		Migrating: atomic.LoadInt32(&n.Migrating),
		Timestamp: n.Timestamp,
		Weight:    n.Weight,
	}
}

// Marshal serializes the node to JSON
func (n *Node) Marshal() ([]byte, error) {
	return json.Marshal(n)
}

// Unmarshal deserializes the node from JSON
func Unmarshal(data []byte) (*Node, error) {
	var n Node
	if err := json.Unmarshal(data, &n); err != nil {
		return nil, err
	}
	return &n, nil
}

// UnmarshalFunc deserializes a node from an etcd key/value pair.
//
// NOTE: it does NOT satisfy naming.Unmarshaller[provider.NodeEntryI], whose
// shape is func(k, v string) provider.NodeEntryI. To pass a node decoder to
// NewEtcdNodeDiscovery, write the adapter inline:
//
//	func(k, v string) provider.NodeEntryI {
//	    n, err := node.Unmarshal([]byte(v))
//	    if err != nil {
//	        return nil
//	    }
//	    return n
//	}
func UnmarshalFunc(key, value []byte) (provider.NodeEntryI, error) {
	return Unmarshal(value)
}

var _ provider.NodeEntryI = (*Node)(nil)
