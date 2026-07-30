package hashring

import (
	"fmt"
	"hash/fnv"
	"math"
	"strconv"
	"testing"

	"github.com/google/uuid"
)

func TestNew(t *testing.T) {
	nodes := map[string]string{
		"node-1": "server1",
		"node-2": "server2",
		"node-3": "server3",
	}
	ring := New(nodes)

	if ring.Len() != 3 {
		t.Errorf("Len() = %d, want 3", ring.Len())
	}
}

func TestGet(t *testing.T) {
	nodes := map[string]string{
		"node-1": "server1",
		"node-2": "server2",
		"node-3": "server3",
	}
	ring := New(nodes)

	val, ok := ring.Get("user:12345")
	if !ok {
		t.Error("Get() returned false, want true")
	}
	if val == "" {
		t.Error("Get() returned empty value")
	}
}

func TestGetConsistency(t *testing.T) {
	nodes := map[string]string{
		"node-1": "server1",
		"node-2": "server2",
		"node-3": "server3",
	}
	ring := New(nodes)

	key := "user:12345"
	first, _ := ring.Get(key)

	for i := 0; i < 100; i++ {
		val, _ := ring.Get(key)
		if val != first {
			t.Errorf("Get(%q) = %q, want %q (inconsistent)", key, val, first)
		}
	}
}

func TestGetDistribution(t *testing.T) {
	nodes := map[string]string{
		"node-1": "server1",
		"node-2": "server2",
		"node-3": "server3",
	}
	ring := New(nodes)

	seen := make(map[string]bool)
	for i := 0; i < 1000; i++ {
		val, _ := ring.Get("key:" + strconv.Itoa(i))
		seen[val] = true
	}

	if len(seen) < 2 {
		t.Errorf("Keys distributed to only %d nodes, want >= 2", len(seen))
	}
}

func TestGetEmpty(t *testing.T) {
	ring := New[string](nil)

	val, ok := ring.Get("any-key")
	if ok {
		t.Error("Get() on empty ring returned true, want false")
	}
	if val != "" {
		t.Errorf("Get() on empty ring returned %q, want empty", val)
	}
	if ring.Len() != 0 {
		t.Errorf("Len() = %d, want 0", ring.Len())
	}
}

func TestGetSingleNode(t *testing.T) {
	nodes := map[string]string{
		"only-node": "single-server",
	}
	ring := New(nodes)

	for i := 0; i < 100; i++ {
		val, ok := ring.Get("key:" + strconv.Itoa(i))
		if !ok {
			t.Error("Get() returned false")
		}
		if val != "single-server" {
			t.Errorf("Get() = %q, want single-server", val)
		}
	}
}

func TestWithReplicas(t *testing.T) {
	nodes := map[string]string{
		"node-1": "server1",
		"node-2": "server2",
	}

	ring := New(nodes, WithReplicas(10))
	if ring.Len() != 2 {
		t.Errorf("Len() = %d, want 2", ring.Len())
	}

	_, ok := ring.Get("test-key")
	if !ok {
		t.Error("Get() returned false")
	}
}

func TestWithReplicasInvalid(t *testing.T) {
	nodes := map[string]string{
		"node-1": "server1",
	}

	// 无效值应被忽略，使用默认值
	ring := New(nodes, WithReplicas(0))
	_, ok := ring.Get("test-key")
	if !ok {
		t.Error("Get() returned false")
	}

	ring = New(nodes, WithReplicas(-1))
	_, ok = ring.Get("test-key")
	if !ok {
		t.Error("Get() returned false")
	}
}

func TestWithHashFunc(t *testing.T) {
	nodes := map[string]string{
		"node-1": "server1",
		"node-2": "server2",
	}

	salt := []byte("test-salt")
	customHash := func(data []byte) uint32 {
		h := fnv.New32a()
		_, _ = h.Write(salt) // hash.Hash.Write 契约上恒返回 nil error
		_, _ = h.Write(data) // hash.Hash.Write 契约上恒返回 nil error
		return h.Sum32()
	}

	ring1 := New(nodes)
	ring2 := New(nodes, WithHashFunc(customHash))

	key := "test-key"
	val1, _ := ring1.Get(key)
	val2, _ := ring2.Get(key)

	// 主要验证功能正常，不强制要求结果不同
	if val1 == "" || val2 == "" {
		t.Error("Get() returned empty value")
	}
}

func TestWithHashFuncNil(t *testing.T) {
	nodes := map[string]string{
		"node-1": "server1",
	}

	// nil 应被忽略，使用默认值
	ring := New(nodes, WithHashFunc(nil))
	_, ok := ring.Get("test-key")
	if !ok {
		t.Error("Get() returned false")
	}
}

func TestDeterministic(t *testing.T) {
	nodes := map[string]string{
		"node-1": "server1",
		"node-2": "server2",
		"node-3": "server3",
	}

	ring1 := New(nodes)
	ring2 := New(nodes)

	for i := 0; i < 100; i++ {
		key := "key:" + strconv.Itoa(i)
		val1, _ := ring1.Get(key)
		val2, _ := ring2.Get(key)
		if val1 != val2 {
			t.Errorf("Different rings returned different values for key %q: %q vs %q", key, val1, val2)
		}
	}
}

func TestPointerValues(t *testing.T) {
	type Server struct {
		Name string
		Port int
	}

	nodes := map[string]*Server{
		"node-1": {Name: "server1", Port: 8080},
		"node-2": {Name: "server2", Port: 8081},
	}

	ring := New(nodes)
	val, ok := ring.Get("test-key")
	if !ok {
		t.Error("Get() returned false")
	}
	if val == nil {
		t.Error("Get() returned nil")
	}
}

// =============================================================================
// 分布均匀性测试
// =============================================================================

// nodePatterns 定义不同的节点字符串模式
var nodePatterns = map[string]func(i int) string{
	"node-N":  func(i int) string { return fmt.Sprintf("node-%d", i) },
	"ip:port": func(i int) string { return fmt.Sprintf("192.168.%d.%d:8080", i/256, i%256) },
	"domain":  func(i int) string { return fmt.Sprintf("server%d.example.com", i) },
	"uuid":    func(i int) string { return uuid.NewString() },
}

// keyPatterns 定义不同的查询字符串模式
var keyPatterns = map[string]func(i int) string{
	"user:N":       func(i int) string { return fmt.Sprintf("user:%d", i) },
	"order:N":      func(i int) string { return fmt.Sprintf("order:%d", i) },
	"cache:item:N": func(i int) string { return fmt.Sprintf("cache:item:%d", i) },
	"uuid":         func(i int) string { return uuid.NewString() },
}

type distributionStats struct {
	mean   float64
	stdDev float64
	cv     float64 // 变异系数 = stdDev / mean
	min    int
	max    int
}

func calcStats(counts map[string]int) distributionStats {
	if len(counts) == 0 {
		return distributionStats{}
	}

	var sum int
	min, max := int(^uint(0)>>1), 0
	for _, c := range counts {
		sum += c
		if c < min {
			min = c
		}
		if c > max {
			max = c
		}
	}

	mean := float64(sum) / float64(len(counts))

	var variance float64
	for _, c := range counts {
		diff := float64(c) - mean
		variance += diff * diff
	}
	variance /= float64(len(counts))
	stdDev := math.Sqrt(variance)

	cv := 0.0
	if mean > 0 {
		cv = stdDev / mean
	}

	return distributionStats{
		mean:   mean,
		stdDev: stdDev,
		cv:     cv,
		min:    min,
		max:    max,
	}
}

// TestDistributionUniformity 输出各种节点/key 模式下的分布统计，供人工分析，不做断言。
func TestDistributionUniformity(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping distribution test in short mode")
	}

	const (
		nodeCount = 500
		keyCount  = 100000
	)
	replicaCounts := []int{20, 100, 500, 1000}

	fmt.Println("\n=== HashRing Distribution Uniformity Test ===")
	fmt.Printf("Nodes: %d, Keys: %d\n\n", nodeCount, keyCount)

	for nodePatternName, nodePatternFunc := range nodePatterns {
		for keyPatternName, keyPatternFunc := range keyPatterns {
			fmt.Printf("--- Node Pattern: %s, Key Pattern: %s ---\n", nodePatternName, keyPatternName)
			fmt.Printf("%-10s %10s %10s %10s %10s %10s\n", "Replicas", "Mean", "StdDev", "CV", "Min", "Max")

			for _, replicas := range replicaCounts {
				nodes := make(map[string]string, nodeCount)
				for i := 0; i < nodeCount; i++ {
					nodeKey := nodePatternFunc(i)
					nodes[nodeKey] = nodeKey
				}

				ring := New(nodes, WithReplicas(replicas))

				counts := make(map[string]int)
				for i := 0; i < keyCount; i++ {
					key := keyPatternFunc(i)
					val, _ := ring.Get(key)
					counts[val]++
				}

				stats := calcStats(counts)
				fmt.Printf("%-10d %10.2f %10.2f %10.4f %10d %10d\n",
					replicas, stats.mean, stats.stdDev, stats.cv, stats.min, stats.max)
			}
			fmt.Println()
		}
	}
}

// =============================================================================
// Benchmark
// =============================================================================

func BenchmarkNew10(b *testing.B) {
	benchmarkNew(b, 10)
}

func BenchmarkNew100(b *testing.B) {
	benchmarkNew(b, 100)
}

func BenchmarkNew500(b *testing.B) {
	benchmarkNew(b, 500)
}

func benchmarkNew(b *testing.B, nodeCount int) {
	nodes := make(map[string]string, nodeCount)
	for i := 0; i < nodeCount; i++ {
		key := fmt.Sprintf("node-%d", i)
		nodes[key] = key
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		New(nodes)
	}
}

func BenchmarkGet(b *testing.B) {
	nodes := make(map[string]string, 100)
	for i := range 100 {
		key := fmt.Sprintf("node-%d", i)
		nodes[key] = key
	}
	ring := New(nodes)

	keys := make([]string, 1000)
	for i := range 1000 {
		keys[i] = fmt.Sprintf("key-%d", i)
	}

	b.ResetTimer()
	for i := range b.N {
		ring.Get(keys[i%1000])
	}
}
