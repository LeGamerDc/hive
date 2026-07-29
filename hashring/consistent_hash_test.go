package hashring

import (
	"fmt"
	"math"
	"testing"
)

func TestConsistentHashBasic(t *testing.T) {
	dataMap := map[string]any{
		"node1": "node1-value",
		"node2": "node2-value",
		"node3": "node3-value",
	}

	ch := NewConsistentHash(dataMap, DefaultReplicas)

	// Verify ring is not empty
	if ch.Len() == 0 {
		t.Error("ring should not be empty")
	}

	// Verify picks work
	result := ch.PickByKey("test-key")
	if result == nil {
		t.Error("PickByKey returned nil")
	}
}

func TestConsistentHashDistribution(t *testing.T) {
	nodes := []string{"node1", "node2", "node3", "node4", "node5"}
	dataMap := make(map[string]any)
	for _, n := range nodes {
		dataMap[n] = n
	}

	ch := NewConsistentHash(dataMap, DefaultReplicas)

	// Count distribution
	counts := make(map[string]int)
	total := 10000

	for i := range total {
		key := fmt.Sprintf("user-%d", i)
		result := ch.PickByKey(key)
		if result != nil {
			counts[result.(string)]++
		}
	}

	// Verify all nodes get some keys
	for _, n := range nodes {
		if counts[n] == 0 {
			t.Errorf("node %s got no keys", n)
		}
	}

	// Check distribution is reasonably uniform (within 50% of expected)
	expected := total / len(nodes)
	tolerance := float64(expected) * 0.5

	for _, n := range nodes {
		if math.Abs(float64(counts[n]-expected)) > tolerance {
			t.Errorf("node %s got %d keys, expected ~%d", n, counts[n], expected)
		}
	}
}

func TestConsistentHashMigration(t *testing.T) {
	// Initial nodes
	nodes := []string{"node1", "node2", "node3"}
	dataMap := make(map[string]any)
	for _, n := range nodes {
		dataMap[n] = n
	}

	ch := NewConsistentHash(dataMap, DefaultReplicas)

	// Record initial mapping
	total := 1000
	initial := make(map[string]string)
	for i := range total {
		key := fmt.Sprintf("key-%d", i)
		result := ch.PickByKey(key)
		if result != nil {
			initial[key] = result.(string)
		}
	}

	// Add a new node
	dataMap["node4"] = "node4"
	ch2 := NewConsistentHash(dataMap, DefaultReplicas)

	// Count migrations
	migrated := 0
	for key, oldNode := range initial {
		result := ch2.PickByKey(key)
		if result != nil {
			newNode := result.(string)
			if newNode != oldNode {
				migrated++
			}
		}
	}

	// With 4 nodes, expect ~25% migration (keys moving to new node)
	// Allow 10-40% range
	migrationRate := float64(migrated) / float64(total)
	if migrationRate < 0.10 || migrationRate > 0.40 {
		t.Errorf("migration rate = %.2f, expected 0.10-0.40", migrationRate)
	}
}

func TestConsistentHashEmpty(t *testing.T) {
	ch := NewConsistentHash(map[string]any{}, DefaultReplicas)

	// PickByKey on empty ring should return nil
	result := ch.PickByKey("test")
	if result != nil {
		t.Errorf("PickByKey() on empty ring = %v, want nil", result)
	}
}

func TestConsistentHashSingleNode(t *testing.T) {
	dataMap := map[string]any{
		"only-node": "only-node",
	}
	ch := NewConsistentHash(dataMap, DefaultReplicas)

	// All keys should go to the only node
	for i := range 100 {
		result := ch.PickByKey(fmt.Sprintf("key-%d", i))
		if result == nil || result.(string) != "only-node" {
			t.Errorf("PickByKey() = %v, want only-node", result)
		}
	}
}

func TestConsistentHashDeterministic(t *testing.T) {
	dataMap := map[string]any{
		"node1": "node1",
		"node2": "node2",
		"node3": "node3",
	}

	// Create two identical rings
	ch1 := NewConsistentHash(dataMap, DefaultReplicas)
	ch2 := NewConsistentHash(dataMap, DefaultReplicas)

	// Same key should always get same result
	for i := range 100 {
		key := fmt.Sprintf("user-%d", i)
		r1 := ch1.PickByKey(key)
		r2 := ch2.PickByKey(key)
		if r1 != r2 {
			t.Errorf("key %s: got different results %v vs %v", key, r1, r2)
		}
	}
}
