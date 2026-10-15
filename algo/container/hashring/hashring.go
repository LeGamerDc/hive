// Package hashring provides immutable, weighted consistent hash rings.
// Values are separate from the compact topology, so metadata-only updates can
// share point storage while retaining independent snapshots.
package hashring

import (
	"cmp"
	"encoding/binary"
	"fmt"
	"slices"
	"sort"

	"github.com/cespare/xxhash/v2"
)

// DefaultReplicas gives approximately 4.4% relative standard deviation for
// equal-weight nodes under the independent, uniform hash model.
const DefaultReplicas = 512

// Algorithm identifies the routing protocol. All participants must agree on
// algorithm, replicas, node identities and weights.
const Algorithm = "xxhash64-framed-v2"

const (
	nodeDomain = "hive/hashring/v2/node\x00"
	keyDomain  = "hive/hashring/v2/key\x00"
)

// HashFunc is the original 32-bit customization API. Results are promoted to
// the high 32 bits of the ring. Prefer Hash64Func for new implementations.
type HashFunc func(data []byte) uint32

// Hash64Func must be deterministic, concurrency safe and side-effect free.
// It must not modify or retain data; construction reuses the input buffer.
// Poor hashes can leave nodes with zero ownership. Default xxHash is not
// cryptographic; custom hashes are responsible for their security properties.
type Hash64Func func(data []byte) uint64

type config struct {
	replicas int
	weights  map[string]uint32
	hashFunc Hash64Func
}

type Option func(*config)

// WithReplicas sets points per unit of weight. Nonpositive values panic in New.
func WithReplicas(n int) Option { return func(c *config) { c.replicas = n } }

// WithWeights sets relative integer capacity. Omitted nodes have weight 1.
// Explicit zero weights and unknown node names panic in New. Remove a node from
// the input map to exclude it. Changing one weight only adds/removes its points.
func WithWeights(weights map[string]uint32) Option {
	return func(c *config) { c.weights = weights }
}

// WithHashFunc sets a custom 32-bit hash; nil leaves the current option unchanged.
func WithHashFunc(fn HashFunc) Option {
	return func(c *config) {
		if fn != nil {
			c.hashFunc = func(data []byte) uint64 { return uint64(fn(data)) << 32 }
		}
	}
}

// WithHash64Func sets a custom 64-bit hash; nil leaves the current option unchanged.
func WithHash64Func(fn Hash64Func) Option {
	return func(c *config) {
		if fn != nil {
			c.hashFunc = fn
		}
	}
}

type member struct {
	key    string
	weight uint32
}

type topology struct {
	nodes       []member
	hashes      []uint64
	owners16    []uint16
	owners32    []uint32
	replicas    int
	requested   int
	algorithm   string
	fingerprint uint64
	stats       []NodeStats
}

func (t *topology) owner(i int) int {
	if t.owners16 != nil {
		return int(t.owners16[i])
	}
	return int(t.owners32[i])
}

// Ring is safe for concurrent reads. New and Rebind never retain the input map.
// Values themselves remain caller-owned. A zero Ring behaves as an empty ring.
type Ring[V any] struct {
	topology *topology
	values   []V
	hashFunc Hash64Func // nil selects the allocation-free default string path
}

type point struct {
	hash  uint64
	owner uint32
}

// New builds a ring in O(P log P) time, P = replicas * sum(weights).
// Invalid replicas/weights and size overflow panic before allocating points.
// Ties go to the lexicographically smallest identity, independent of map order.
// Vnode encoding is domain || uint64(len(name)) || name || uint64(index), with
// little endian integers. Index is independent of the replica count.
func New[V any](nodes map[string]V, opts ...Option) *Ring[V] {
	cfg := config{replicas: DefaultReplicas}
	for _, opt := range opts {
		opt(&cfg)
	}
	if cfg.replicas <= 0 {
		panic("hashring: replicas must be positive")
	}
	if uint64(len(nodes)) > uint64(1)<<32 {
		panic("hashring: too many nodes")
	}
	for key, weight := range cfg.weights {
		if _, ok := nodes[key]; !ok {
			panic("hashring: weight for unknown node " + key)
		}
		if weight == 0 {
			panic("hashring: weight must be positive")
		}
	}
	t := &topology{replicas: cfg.replicas, algorithm: Algorithm, nodes: make([]member, 0, len(nodes))}
	if cfg.hashFunc != nil {
		t.algorithm = "custom-framed-v2"
	}
	// The temporary point array occupies 16 bytes per point.
	maxPoints := int(^uint(0)>>1) / 16
	for key := range nodes {
		weight := uint32(1)
		if w, ok := cfg.weights[key]; ok {
			weight = w
		}
		if uint64(weight) > uint64((maxPoints-t.requested)/cfg.replicas) {
			panic("hashring: virtual node count overflows allocation size")
		}
		t.requested += int(weight) * cfg.replicas
		t.nodes = append(t.nodes, member{key, weight})
	}
	slices.SortFunc(t.nodes, func(a, b member) int { return cmp.Compare(a.key, b.key) })
	r := &Ring[V]{topology: t, values: make([]V, len(nodes)), hashFunc: cfg.hashFunc}
	points := make([]point, 0, t.requested)
	var number [8]byte
	var input []byte
	for owner, node := range t.nodes {
		r.values[owner] = nodes[node.key]
		var prefix xxhash.Digest
		prefix.Reset()
		binary.LittleEndian.PutUint64(number[:], uint64(len(node.key)))
		_, _ = prefix.WriteString(nodeDomain)
		_, _ = prefix.Write(number[:])
		_, _ = prefix.WriteString(node.key)
		if cfg.hashFunc != nil {
			input = append(input[:0], nodeDomain...)
			input = append(input, number[:]...)
			input = append(input, node.key...)
			input = append(input, number[:]...)
		}
		for i := range int(node.weight) * cfg.replicas {
			binary.LittleEndian.PutUint64(number[:], uint64(i))
			var hash uint64
			if cfg.hashFunc == nil {
				d := prefix
				_, _ = d.Write(number[:])
				hash = d.Sum64()
			} else {
				copy(input[len(input)-8:], number[:])
				hash = cfg.hashFunc(input)
			}
			points = append(points, point{hash, uint32(owner)})
		}
	}
	slices.SortFunc(points, func(a, b point) int {
		if order := cmp.Compare(a.hash, b.hash); order != 0 {
			return order
		}
		return cmp.Compare(a.owner, b.owner)
	})
	unique := points[:0]
	for _, p := range points {
		if len(unique) == 0 || unique[len(unique)-1].hash != p.hash {
			unique = append(unique, p)
		}
	}
	t.hashes = make([]uint64, len(unique))
	if len(nodes) <= 1<<16 {
		t.owners16 = make([]uint16, len(unique))
	} else {
		t.owners32 = make([]uint32, len(unique))
	}
	t.stats = make([]NodeStats, len(nodes))
	var fingerprint xxhash.Digest
	fingerprint.Reset()
	_, _ = fingerprint.WriteString(t.algorithm)
	binary.LittleEndian.PutUint64(number[:], uint64(t.replicas))
	_, _ = fingerprint.Write(number[:])
	for i, node := range t.nodes {
		t.stats[i] = NodeStats{Key: node.key, Weight: node.weight}
		binary.LittleEndian.PutUint64(number[:], uint64(len(node.key)))
		_, _ = fingerprint.Write(number[:])
		_, _ = fingerprint.WriteString(node.key)
		binary.LittleEndian.PutUint64(number[:], uint64(node.weight))
		_, _ = fingerprint.Write(number[:])
	}
	var encoded [12]byte
	for i, p := range unique {
		t.hashes[i] = p.hash
		if t.owners16 != nil {
			t.owners16[i] = uint16(p.owner)
		} else {
			t.owners32[i] = p.owner
		}
		t.stats[p.owner].Points++
		prev := unique[(i+len(unique)-1)%len(unique)].hash
		t.stats[p.owner].Share += float64(p.hash-prev) / 18446744073709551616.0
		binary.LittleEndian.PutUint64(encoded[:8], p.hash)
		binary.LittleEndian.PutUint32(encoded[8:], p.owner)
		_, _ = fingerprint.Write(encoded[:])
	}
	if len(unique) == 1 {
		t.stats[unique[0].owner].Share = 1
	}
	t.fingerprint = fingerprint.Sum64()
	return r
}

func (r *Ring[V]) keyHash(key string) uint64 {
	if r.hashFunc != nil {
		return r.hashFunc([]byte(keyDomain + key))
	}
	var d xxhash.Digest
	d.Reset()
	_, _ = d.WriteString(keyDomain)
	_, _ = d.WriteString(key)
	return d.Sum64()
}

// Get returns the first clockwise owner, allocating nothing with the default
// hash even for long keys. Single-node lookups bypass hashing and binary search.
func (r *Ring[V]) Get(key string) (V, bool) {
	var zero V
	if r == nil || len(r.values) == 0 {
		return zero, false
	}
	if len(r.values) == 1 {
		return r.values[0], true
	}
	hash := r.keyHash(key)
	t := r.topology
	i := sort.Search(len(t.hashes), func(i int) bool { return t.hashes[i] >= hash })
	if i == len(t.hashes) {
		i = 0
	}
	return r.values[t.owner(i)], true
}

// Rebind replaces values while sharing topology. A different identity set
// returns false. Rebuild with New when weights or configuration change.
func (r *Ring[V]) Rebind(nodes map[string]V) (*Ring[V], bool) {
	if r == nil || r.topology == nil || len(nodes) != len(r.values) {
		return nil, false
	}
	for _, node := range r.topology.nodes {
		if _, ok := nodes[node.key]; !ok {
			return nil, false
		}
	}
	values := make([]V, len(nodes))
	for i, node := range r.topology.nodes {
		values[i] = nodes[node.key]
	}
	return &Ring[V]{topology: r.topology, values: values, hashFunc: r.hashFunc}, true
}

// MatchesWeights compares normalized weights without retaining the supplied map.
func (r *Ring[V]) MatchesWeights(weights map[string]uint32) bool {
	if r == nil || r.topology == nil || len(weights) > len(r.values) {
		return false
	}
	matched := 0
	for _, node := range r.topology.nodes {
		w, ok := weights[node.key]
		if ok {
			matched++
		} else {
			w = 1
		}
		if w != node.weight {
			return false
		}
	}
	return matched == len(weights)
}

// SharesTopology reports whether snapshots share point storage.
func (r *Ring[V]) SharesTopology(other *Ring[V]) bool {
	return r != nil && other != nil && r.topology != nil && r.topology == other.topology
}

// Len returns real node count, including any hidden by custom hash collisions.
func (r *Ring[V]) Len() int {
	if r == nil {
		return 0
	}
	return len(r.values)
}

// VirtualNodes returns the actual point count after collision removal.
func (r *Ring[V]) VirtualNodes() int {
	if r == nil || r.topology == nil {
		return 0
	}
	return len(r.topology.hashes)
}

// NodeStats describes uniform hash-space ownership, not observed request load.
type NodeStats struct {
	Key    string
	Weight uint32
	Points int
	Share  float64
}

// Diagnostics is a detached snapshot. Fingerprint includes canonical membership,
// weights, configuration and actual sorted points; it excludes values.
// PointBytes excludes metadata, values and temporary construction buffers.
type Diagnostics struct {
	Algorithm                                                        string
	Fingerprint                                                      string
	Nodes, Replicas, RequestedPoints, Points, Collisions, PointBytes int
	Owners                                                           []NodeStats
}

func (r *Ring[V]) Diagnostics() Diagnostics {
	if r == nil || r.topology == nil {
		return Diagnostics{}
	}
	t := r.topology
	return Diagnostics{Algorithm: t.algorithm, Fingerprint: fmt.Sprintf("%016x", t.fingerprint),
		Nodes: len(t.nodes), Replicas: t.replicas, RequestedPoints: t.requested, Points: len(t.hashes),
		Collisions: t.requested - len(t.hashes), PointBytes: 8*len(t.hashes) + 2*len(t.owners16) + 4*len(t.owners32),
		Owners: slices.Clone(t.stats)}
}
