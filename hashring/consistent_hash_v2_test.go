package hashring

import (
	"fmt"
	"strconv"
	"strings"
	"testing"

	genericring "github.com/legamerdc/hive/algo/container/hashring"
)

// These identifiers caused an FNV prefix-state collision in the original
// implementation, making every virtual node of one host unreachable.
func TestConsistentHashV2PrefixCollisionRegression(t *testing.T) {
	nodes := map[string]any{
		"node-5c86afad986d62dc": 0,
		"node-39b7b8246b5223f9": 1,
	}
	r := NewConsistentHash(nodes, DefaultReplicas)
	if r.Len() != 2*DefaultReplicas {
		t.Fatalf("vnode count = %d, want %d", r.Len(), 2*DefaultReplicas)
	}
	var counts [2]int
	for i := range 100000 {
		counts[r.PickByKey("request-"+strconv.Itoa(i)).(int)]++
	}
	for node, count := range counts {
		if count < 45000 || count > 55000 {
			t.Errorf("node %d received %d/100000 keys; expected 45%%–55%%", node, count)
		}
	}
}

func TestConsistentHashV2AmbiguousNamesRegression(t *testing.T) {
	nodes := make(map[string]any, 100)
	for i := range 100 {
		nodes["node-"+strconv.Itoa(i)] = i
	}
	r := NewConsistentHash(nodes, DefaultReplicas)
	if r.Len() != len(nodes)*DefaultReplicas {
		t.Fatalf("vnode count = %d, want %d: sequential names must not alias", r.Len(), len(nodes)*DefaultReplicas)
	}
}

func TestConsistentHashV2SharesGenericImplementation(t *testing.T) {
	nodes := map[string]any{"": "empty", "node-1": "a", "node-11": "b", "node\x00#1": "c", "节点:2": "d"}
	core := NewConsistentHash(nodes, DefaultReplicas)
	generic := genericring.New(nodes, genericring.WithReplicas(DefaultReplicas))
	keys := []string{"", "\x00", "节点", strings.Repeat("x", 4096)}
	for i := range 20000 {
		keys = append(keys, "request/"+strconv.Itoa(i))
	}
	for _, key := range keys {
		want, ok := generic.Get(key)
		if !ok || core.PickByKey(key) != want {
			t.Fatalf("core and generic routing differ for %q", key)
		}
	}
}

func TestConsistentHashV2DefaultLookupZeroAllocs(t *testing.T) {
	r := NewConsistentHash(map[string]any{"a": 1, "b": 2}, DefaultReplicas)
	for _, size := range []int{0, 12, 36, 128, 4096} {
		t.Run(fmt.Sprintf("key%d", size), func(t *testing.T) {
			key := strings.Repeat("x", size)
			if allocations := testing.AllocsPerRun(1000, func() {
				if r.PickByKey(key) == nil {
					panic("nonempty ring returned nil")
				}
			}); allocations != 0 {
				t.Errorf("lookup allocated %g times, want 0", allocations)
			}
		})
	}
}
