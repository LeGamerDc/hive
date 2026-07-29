package hashring

import (
	"fmt"
	"hash/fnv"
	"math"
	"strconv"
	"testing"

	"github.com/google/uuid"
)

// TestNew 测试创建哈希环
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

// TestGet 测试基本查询功能
func TestGet(t *testing.T) {
	nodes := map[string]string{
		"node-1": "server1",
		"node-2": "server2",
		"node-3": "server3",
	}
	ring := New(nodes)

	// 测试能获取到节点
	val, ok := ring.Get("user:12345")
	if !ok {
		t.Error("Get() returned false, want true")
	}
	if val == "" {
		t.Error("Get() returned empty value")
	}
}

// TestGetConsistency 测试一致性：相同 key 返回相同节点
func TestGetConsistency(t *testing.T) {
	nodes := map[string]string{
		"node-1": "server1",
		"node-2": "server2",
		"node-3": "server3",
	}
	ring := New(nodes)

	key := "user:12345"
	first, _ := ring.Get(key)

	// 多次查询应返回相同结果
	for i := 0; i < 100; i++ {
		val, _ := ring.Get(key)
		if val != first {
			t.Errorf("Get(%q) = %q, want %q (inconsistent)", key, val, first)
		}
	}
}

// TestGetDistribution 测试不同 key 能分布到不同节点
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

	// 1000 个 key 应该分布到多个节点
	if len(seen) < 2 {
		t.Errorf("Keys distributed to only %d nodes, want >= 2", len(seen))
	}
}

// TestGetEmpty 测试空环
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

// TestGetSingleNode 测试单节点
func TestGetSingleNode(t *testing.T) {
	nodes := map[string]string{
		"only-node": "single-server",
	}
	ring := New(nodes)

	// 所有 key 都应路由到唯一的节点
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

// TestWithReplicas 测试自定义虚拟节点数
func TestWithReplicas(t *testing.T) {
	nodes := map[string]string{
		"node-1": "server1",
		"node-2": "server2",
	}

	// 使用较少的虚拟节点
	ring := New(nodes, WithReplicas(10))
	if ring.Len() != 2 {
		t.Errorf("Len() = %d, want 2", ring.Len())
	}

	// 验证功能正常
	_, ok := ring.Get("test-key")
	if !ok {
		t.Error("Get() returned false")
	}
}

// TestWithReplicasInvalid 测试无效的 replicas 值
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

// TestWithHashFunc 测试自定义哈希函数
func TestWithHashFunc(t *testing.T) {
	nodes := map[string]string{
		"node-1": "server1",
		"node-2": "server2",
	}

	// 使用带盐的哈希函数
	salt := []byte("test-salt")
	customHash := func(data []byte) uint32 {
		h := fnv.New32a()
		h.Write(salt)
		h.Write(data)
		return h.Sum32()
	}

	ring1 := New(nodes)
	ring2 := New(nodes, WithHashFunc(customHash))

	// 不同哈希函数可能产生不同的分布
	key := "test-key"
	val1, _ := ring1.Get(key)
	val2, _ := ring2.Get(key)

	// 主要验证功能正常，不强制要求结果不同
	if val1 == "" || val2 == "" {
		t.Error("Get() returned empty value")
	}
}

// TestWithHashFuncNil 测试 nil 哈希函数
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

// TestDeterministic 测试确定性：相同输入产生相同的环
func TestDeterministic(t *testing.T) {
	nodes := map[string]string{
		"node-1": "server1",
		"node-2": "server2",
		"node-3": "server3",
	}

	ring1 := New(nodes)
	ring2 := New(nodes)

	// 相同输入应产生相同分布
	for i := 0; i < 100; i++ {
		key := "key:" + strconv.Itoa(i)
		val1, _ := ring1.Get(key)
		val2, _ := ring2.Get(key)
		if val1 != val2 {
			t.Errorf("Different rings returned different values for key %q: %q vs %q", key, val1, val2)
		}
	}
}

// TestPointerValues 测试指针类型值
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

// distributionStats 计算分布统计信息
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

// TestDistributionUniformity 测试分布均匀性
// 这个测试输出详细的统计信息供人工分析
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
				// 创建节点
				nodes := make(map[string]string, nodeCount)
				for i := 0; i < nodeCount; i++ {
					nodeKey := nodePatternFunc(i)
					nodes[nodeKey] = nodeKey
				}

				ring := New(nodes, WithReplicas(replicas))

				// 统计分布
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
	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("node-%d", i)
		nodes[key] = key
	}
	ring := New(nodes)

	keys := make([]string, 1000)
	for i := 0; i < 1000; i++ {
		keys[i] = fmt.Sprintf("key-%d", i)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ring.Get(keys[i%1000])
	}
}
