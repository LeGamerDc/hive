package hashring

import (
	"encoding/binary"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/cespare/xxhash/v2"
)

func v2Nodes(n int, style string) map[string]string {
	nodes := make(map[string]string, n)
	for i := range n {
		var key string
		switch style {
		case "decimal":
			key = fmt.Sprintf("node-%d", i)
		case "padded":
			key = fmt.Sprintf("node-%04d", i)
		case "ip":
			key = fmt.Sprintf("10.%d.%d.%d:8080", i/65536, i/256%256, i%256)
		case "path":
			key = fmt.Sprintf("/hive/game/zone-1/node-%d", i)
		}
		nodes[key] = key
	}
	return nodes
}

func v2OwnerAt(r *Ring[string], h uint64) string {
	i, _ := slices.BinarySearch(r.topology.hashes, h)
	if i == len(r.topology.hashes) {
		i = 0
	}
	if len(r.topology.owners16) != 0 {
		return r.values[r.topology.owners16[i]]
	}
	return r.values[r.topology.owners32[i]]
}

// Check both rings' complete interval partition, including the point on either
// side of every boundary. This proves the mapping property, not a sample rate.
func v2AssertMonotonic(t *testing.T, a, b *Ring[string], allowed func(string, string) bool) {
	t.Helper()
	boundaries := append(slices.Clone(a.topology.hashes), b.topology.hashes...)
	slices.Sort(boundaries)
	boundaries = slices.Compact(boundaries)
	changed := 0
	for _, h := range boundaries {
		for _, q := range []uint64{h - 1, h, h + 1} {
			old, next := v2OwnerAt(a, q), v2OwnerAt(b, q)
			if old != next {
				changed++
				if !allowed(old, next) {
					t.Fatalf("illegal movement at %016x: %q -> %q", q, old, next)
				}
			}
		}
	}
	if changed == 0 {
		t.Fatal("fixture did not exercise changed ownership")
	}
}

func TestV2MembershipAndWeightMonotonicity(t *testing.T) {
	nodes := v2Nodes(24, "decimal")
	a := New(nodes)
	nodes["new-node"] = "new-node"
	b := New(nodes)
	v2AssertMonotonic(t, a, b, func(_, next string) bool { return next == "new-node" })
	delete(nodes, "node-11")
	c := New(nodes)
	v2AssertMonotonic(t, b, c, func(old, _ string) bool { return old == "node-11" })
	d := New(nodes, WithWeights(map[string]uint32{"node-1": 3}))
	v2AssertMonotonic(t, c, d, func(_, next string) bool { return next == "node-1" })
	v2AssertMonotonic(t, d, c, func(old, _ string) bool { return old == "node-1" })
}

func TestV2ReplicaPrefixStable(t *testing.T) {
	nodes := v2Nodes(20, "decimal")
	a, b := New(nodes, WithReplicas(37)), New(nodes, WithReplicas(113))
	for _, h := range a.topology.hashes {
		i, ok := slices.BinarySearch(b.topology.hashes, h)
		if !ok || v2OwnerAt(a, h) != v2OwnerAt(b, b.topology.hashes[i]) {
			t.Fatalf("existing vnode %016x moved when replica count changed", h)
		}
	}
}

func TestV2ExactArcDistribution(t *testing.T) {
	for _, style := range []string{"decimal", "padded", "ip", "path"} {
		t.Run(style, func(t *testing.T) {
			r := New(v2Nodes(100, style))
			d := r.Diagnostics()
			if d.Points != 100*DefaultReplicas || d.Collisions != 0 || d.RequestedPoints != d.Points {
				t.Fatalf("unexpected point loss: %+v", d)
			}
			var total, variance float64
			minRatio, maxRatio := math.Inf(1), 0.0
			for _, node := range d.Owners {
				total += node.Share
				ratio := 100 * node.Share
				variance += (ratio - 1) * (ratio - 1)
				minRatio = math.Min(minRatio, ratio)
				maxRatio = math.Max(maxRatio, ratio)
				if node.Points != DefaultReplicas {
					t.Errorf("%s points=%d", node.Key, node.Points)
				}
			}
			cv := math.Sqrt(variance / 100)
			if math.Abs(total-1) > 1e-12 {
				t.Errorf("total share %.16f, want 1", total)
			}
			if cv > 0.065 || minRatio < 0.80 || maxRatio > 1.25 {
				t.Errorf("uneven ring: CV=%.5f min/mean=%.4f max/mean=%.4f", cv, minRatio, maxRatio)
			}
			t.Logf("replicas=%d points=%d CV=%.6f min/mean=%.6f max/mean=%.6f point_bytes=%d", DefaultReplicas, d.Points, cv, minRatio, maxRatio, d.PointBytes)
		})
	}
}

func TestV2WeightsAndDiagnostics(t *testing.T) {
	weights := map[string]uint32{"a": 1, "b": 2, "c": 4}
	r := New(map[string]string{"a": "a", "b": "b", "c": "c"}, WithWeights(weights), WithReplicas(4096))
	weights["c"] = 100 // caller mutation must not affect an immutable ring.
	d := r.Diagnostics()
	if d.RequestedPoints != 7*4096 || d.Nodes != 3 || d.Points != 7*4096 || d.Collisions != 0 {
		t.Fatalf("unexpected diagnostics: %+v", d)
	}
	for _, s := range d.Owners {
		weight := map[string]uint32{"a": 1, "b": 2, "c": 4}[s.Key]
		want := float64(weight) / 7
		if s.Weight != weight || s.Points != int(weight)*4096 || math.Abs(s.Share/want-1) > 0.06 {
			t.Errorf("node stats=%+v, expected share=%g", s, want)
		}
	}
	// Diagnostics must not leak mutable topology slices.
	d.Owners[0].Key = "modified"
	if r.Diagnostics().Owners[0].Key == "modified" {
		t.Fatal("diagnostics mutates ring")
	}
	if !r.MatchesWeights(map[string]uint32{"b": 2, "c": 4}) || r.MatchesWeights(nil) {
		t.Fatal("weight identity mismatch")
	}
}

func TestV2RebindSnapshotIsolation(t *testing.T) {
	nodes := map[string]string{"a": "old-a", "b": "old-b"}
	r := New(nodes)
	updated := map[string]string{"a": "new-a", "b": "new-b"}
	next, ok := r.Rebind(updated)
	if !ok || next.topology != r.topology {
		t.Fatal("same members did not reuse topology")
	}
	updated["a"] = "mutation"
	nodes["a"] = "mutation"
	if next.Diagnostics().Fingerprint != r.Diagnostics().Fingerprint {
		t.Fatal("rebind changed fingerprint")
	}
	for i := range 10000 {
		key := strconv.Itoa(i)
		old, _ := r.Get(key)
		current, _ := next.Get(key)
		if !strings.HasPrefix(old, "old-") || current != "new-"+strings.TrimPrefix(old, "old-") {
			t.Fatalf("snapshot values changed: %q %q", old, current)
		}
	}
	for _, other := range []map[string]string{nil, {"a": "x"}, {"a": "x", "c": "y"}, {"a": "x", "b": "y", "c": "z"}} {
		if _, ok := r.Rebind(other); ok {
			t.Fatalf("rebound different members: %v", other)
		}
	}
	empty := New[string](nil)
	if rebound, ok := empty.Rebind(map[string]string{}); !ok || rebound.topology != empty.topology {
		t.Fatal("empty rebind failed")
	}
}

func TestV2DeterministicFingerprintAndMapping(t *testing.T) {
	nodes := map[string]string{"": "empty", "a#1": "one", "a\x00": "zero", "节点": "unicode", "a": "a"}
	r := New(nodes)
	for repeat := range 10 {
		reordered := make(map[string]string, len(nodes))
		keys := []string{"a", "节点", "a\x00", "a#1", ""}
		if repeat%2 == 0 {
			slices.Reverse(keys)
		}
		for _, key := range keys {
			reordered[key] = nodes[key]
		}
		next := New(reordered)
		if r.Diagnostics().Fingerprint != next.Diagnostics().Fingerprint || !reflect.DeepEqual(r.topology.hashes, next.topology.hashes) {
			t.Fatal("map order changed topology")
		}
		for i := range 1000 {
			a, _ := r.Get(strconv.Itoa(i))
			b, _ := next.Get(strconv.Itoa(i))
			if a != b {
				t.Fatal("map order changed routing")
			}
		}
	}
	if r.Diagnostics().Fingerprint == New(nodes, WithReplicas(DefaultReplicas+1)).Diagnostics().Fingerprint {
		t.Fatal("replica change omitted from fingerprint")
	}
	if r.Diagnostics().Fingerprint == New(nodes, WithWeights(map[string]uint32{"a": 2})).Diagnostics().Fingerprint {
		t.Fatal("weight change omitted from fingerprint")
	}
}

func TestV2LookupBoundariesAndCollisions(t *testing.T) {
	// Queries use a disjoint marker that lets this test request exact uint64
	// positions through public Get, including zero, MaxUint64 and wrap-around.
	hash := func(data []byte) uint64 {
		if len(data) == len(keyDomain)+13 && string(data[:len(keyDomain)+5]) == keyDomain+"probe" {
			return binary.BigEndian.Uint64(data[len(keyDomain)+5:])
		}
		return xxhash.Sum64(data)
	}
	r := New(map[string]string{"a": "a", "b": "b", "c": "c"}, WithReplicas(5), WithHash64Func(hash))
	queries := []uint64{0, math.MaxUint64}
	for _, h := range r.topology.hashes {
		queries = append(queries, h-1, h, h+1)
	}
	for _, h := range queries {
		var key [13]byte
		copy(key[:], "probe")
		binary.BigEndian.PutUint64(key[5:], h)
		got, ok := r.Get(string(key[:]))
		if !ok || got != v2OwnerAt(r, h) {
			t.Fatalf("boundary %016x got %q, want %q", h, got, v2OwnerAt(r, h))
		}
	}
	collided := New(map[string]string{"b": "b", "a": "a"}, WithReplicas(7), WithHash64Func(func([]byte) uint64 { return 0 }))
	d := collided.Diagnostics()
	if d.Points != 1 || d.Collisions != 13 || collided.VirtualNodes() != 1 {
		t.Fatalf("bad collision diagnostics: %+v", d)
	}
	for _, node := range d.Owners {
		if node.Key == "a" && (node.Points != 1 || node.Share != 1) {
			t.Fatalf("deterministic collision winner: %+v", node)
		}
		if node.Key == "b" && (node.Points != 0 || node.Share != 0) {
			t.Fatalf("shadowed node: %+v", node)
		}
	}
	got, _ := collided.Get("any")
	if got != "a" {
		t.Fatalf("collision winner %q, want a", got)
	}
	legacy32 := New(map[string]string{"a": "a"}, WithReplicas(1), WithHashFunc(func([]byte) uint32 { return 42 }))
	if legacy32.topology.hashes[0] != uint64(42)<<32 {
		t.Fatal("32-bit custom hash did not expand into ring space")
	}
}

func TestV2InvalidWeightsAndOverflow(t *testing.T) {
	cases := []struct {
		name    string
		nodes   map[string]string
		options []Option
	}{
		{"zero-weight", map[string]string{"a": "a"}, []Option{WithWeights(map[string]uint32{"a": 0})}},
		{"unknown-weight", map[string]string{"a": "a"}, []Option{WithWeights(map[string]uint32{"missing": 1})}},
		{"point-overflow", map[string]string{"a": "a", "b": "b"}, []Option{WithReplicas(int(^uint(0) >> 1))}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("invalid config must panic")
				}
			}()
			New(tc.nodes, tc.options...)
		})
	}
}

func TestV2ConcurrentSnapshots(t *testing.T) {
	r := New(v2Nodes(20, "decimal"))
	var wg sync.WaitGroup
	for worker := range 12 {
		wg.Go(func() {
			for i := range 3000 {
				key := strconv.Itoa(i)
				a, _ := r.Get(key)
				next, ok := r.Rebind(v2Nodes(20, "decimal"))
				if !ok {
					t.Error("rebind failed")
					return
				}
				b, _ := next.Get(key)
				if a != b {
					t.Error("concurrent route changed")
					return
				}
				if i%1000 == 0 {
					_ = r.Diagnostics()
				}
				_ = worker
			}
		})
	}
	wg.Wait()
}

func TestV2DefaultLookupZeroAllocs(t *testing.T) {
	r := New(v2Nodes(100, "path"))
	for _, size := range []int{0, 12, 36, 128, 4096} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			key := strings.Repeat("x", size)
			if n := testing.AllocsPerRun(1000, func() {
				if _, ok := r.Get(key); !ok {
					panic("empty")
				}
			}); n != 0 {
				t.Errorf("lookup allocs=%g, want 0", n)
			}
		})
	}
}

func TestV2OwnerIndexWidthBoundary(t *testing.T) {
	for _, count := range []int{1 << 16, 1<<16 + 1} {
		t.Run(strconv.Itoa(count), func(t *testing.T) {
			nodes := v2Nodes(count, "decimal")
			r := New(nodes, WithReplicas(1))
			if count <= 1<<16 {
				if len(r.topology.owners16) != count || r.topology.owners32 != nil {
					t.Fatal("65536 nodes should fit in uint16 owner indices")
				}
			} else if len(r.topology.owners32) != count || r.topology.owners16 != nil {
				t.Fatal("65537 nodes must use uint32 owner indices")
			}
			seen := make(map[string]bool, count)
			for _, h := range r.topology.hashes {
				seen[v2OwnerAt(r, h)] = true
			}
			if len(seen) != count {
				t.Fatalf("owner index truncation: got %d reachable nodes, want %d", len(seen), count)
			}
		})
	}
}

func TestV2StreamingHashMatchesReference(t *testing.T) {
	nodes := map[string]string{
		"": "empty", "node-1": "one", "node-11": "eleven",
		"node\x00#2": "binary", "节点": "unicode", strings.Repeat("z", 257): "long",
	}
	streamed := New(nodes, WithReplicas(71))
	reference := New(nodes, WithReplicas(71), WithHash64Func(xxhash.Sum64))
	if !slices.Equal(streamed.topology.hashes, reference.topology.hashes) || !slices.Equal(streamed.topology.owners16, reference.topology.owners16) {
		t.Fatal("prefix-copy hashing changed the serialized vnode byte stream")
	}
	keys := []string{"", "\x00", "节点/二", "node-1#2", strings.Repeat("key", 1024)}
	for i := range 10000 {
		keys = append(keys, "request-"+strconv.Itoa(i))
	}
	for _, key := range keys {
		got, ok := streamed.Get(key)
		want, expectedOK := reference.Get(key)
		if got != want || ok != expectedOK {
			t.Fatalf("streamed Get(%q)=%q, want %q", key, got, want)
		}
	}
}

// This fixture pins the v2 routing protocol across architectures and future
// refactors. Intentional protocol changes must update the fixture explicitly.
func TestV2ProtocolGolden(t *testing.T) {
	r := New(map[string]string{
		"": "empty", "node-1": "one", "node-11": "eleven", "node\x00#2": "binary", "节点": "unicode",
	})
	if got := r.Diagnostics().Fingerprint; got != "e2d0d1abd699e21d" {
		t.Fatalf("protocol fingerprint changed: %s", got)
	}
	for key, want := range map[string]string{
		"": "empty", "\x00": "binary", "节点/二": "binary", "node-1#2": "empty",
		"request-0": "eleven", "request-1": "eleven", "request-2": "one", "request-3": "eleven",
	} {
		if got, ok := r.Get(key); !ok || got != want {
			t.Errorf("Get(%q) = %q, %t; want %q, true", key, got, ok, want)
		}
	}
}
