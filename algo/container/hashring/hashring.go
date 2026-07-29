// Package hashring 提供一个不可变的一致性哈希环。
//
// 一致性哈希把 key 分布到一组节点上，节点增减时只有相邻区间的 key 需要改归属，
// 适用于分布式缓存、有状态服务路由、负载均衡等场景。
//
// # 不可变
//
// Ring 一经 New 就完全只读：没有 Add/Remove，也没有任何锁。
// 默认哈希或满足下述 HashFunc 契约时，可以被任意多个 goroutine 并发读取。
// 成员变化的处理方式是**重建整个环再原子换掉指针**：
//
//	var cur atomic.Pointer[hashring.Ring[*Server]]
//	cur.Store(hashring.New(nodes)) // 成员变化时重新构建并 Store
//	srv, ok := cur.Load().Get("user:12345")
//
// # 最小用法
//
//	nodes := map[string]*Server{
//	    "10.0.0.1:8080": s1,
//	    "10.0.0.2:8080": s2,
//	}
//	ring := hashring.New(nodes)
//	srv, ok := ring.Get("user:12345") // ok == false 仅当环为空
//
// map 的 key 只用于计算节点在环上的位置，value 是查询返回的东西，两者可以毫不相关。
//
// # 自定义哈希
//
// 默认哈希函数是 fnv32a。它对结构化 key（user:1、user:2……）的分散度一般，
// 想要更均匀的分布，换哈希函数比堆虚拟节点数更有效（数据见 README）。
// WithHashFunc 同时也是加盐的入口——同一组节点用不同的盐可以得到互不相关的两套环：
//
//	salt := []byte("my-service-salt")
//	ring := hashring.New(nodes, hashring.WithHashFunc(func(data []byte) uint32 {
//	    h := fnv.New32a()
//	    h.Write(salt)
//	    h.Write(data)
//	    return h.Sum32()
//	}))
package hashring

import (
	"hash/fnv"
	"sort"
	"strconv"
)

// HashFunc 定义哈希函数签名。它必须在 Ring 的整个生命周期内对同一输入稳定，
// 不得修改 data、不得依赖可变共享状态，并且必须无副作用、可并发重入。
//
// 输出还应具有足够熵和低碰撞率：虚拟节点发生碰撞时后来的节点会被跳过，
// 常量或低熵 HashFunc 可能让部分真实节点完全不可达。该质量约束不会被 New 自动验证。
// 环上的位置空间是 uint32，即 [0, 2^32)。
type HashFunc func(data []byte) uint32

// Ring 是一个一致性哈希环。构造完成后完全只读，可被多个 goroutine 并发使用，
// 不需要额外加锁；使用自定义 HashFunc 时，该函数也必须并发安全。
// 零值不可用，必须通过 New 创建。
type Ring[V any] struct {
	keys     []uint32     // 有序的哈希值列表
	ring     map[uint32]V // 哈希值 -> 节点映射
	nodeLen  int          // 实际节点数
	hashFunc HashFunc     // 哈希函数
}

// config 存储配置选项。
type config struct {
	replicas int
	hashFunc HashFunc
}

// Option 配置选项函数类型。
type Option func(*config)

// WithReplicas 设置每个真实节点的虚拟节点数，默认 100；n <= 0 时忽略本选项。
//
// 提高它能改善分布均匀性，但收益递减：默认哈希函数下超过 500 之后基本不再变好，
// 而内存和构建耗时是线性增长的（实测数据见 README）。
func WithReplicas(n int) Option {
	return func(c *config) {
		if n > 0 {
			c.replicas = n
		}
	}
}

// WithHashFunc 设置自定义哈希函数，默认 fnv32a；fn 为 nil 时忽略本选项。
//
// 同一个 fn 同时用于虚拟节点定位和 Get 的 key 定位，所以换掉它会让整个环重新洗牌，
// 只能在构造时决定。fn 必须稳定、纯净、并发安全并具有足够低的碰撞率，详见
// HashFunc 契约。常见用途是换更好的散列，或者加盐得到互不相关的多套环：
//
//	salt := []byte("my-salt")
//	hashring.WithHashFunc(func(data []byte) uint32 {
//	    h := fnv.New32a()
//	    h.Write(salt)
//	    h.Write(data)
//	    return h.Sum32()
//	})
func WithHashFunc(fn HashFunc) Option {
	return func(c *config) {
		if fn != nil {
			c.hashFunc = fn
		}
	}
}

// defaultHashFunc 默认哈希函数，使用 fnv32a。
func defaultHashFunc(data []byte) uint32 {
	h := fnv.New32a()
	h.Write(data)
	return h.Sum32()
}

// New 构建一致性哈希环。
//
// nodes 是 "节点标识 -> 节点值" 的映射：标识（通常是 addr、registerKey 之类的稳定字符串）
// 只用于计算它在环上的位置，值是 Get 命中时返回的东西。nodes 为空（含 nil）时得到一个
// 合法但永远返回 false 的空环。New 不持有 nodes，返回后调用方可以随意改动它。
//
// 相同的 nodes 与选项必定得到相同的环，与 map 的遍历顺序无关。
//
// 复杂度 O(N log N)、空间 O(N)，N = len(nodes) * replicas。
// 节点数乘以 replicas 达到十万量级时会有极少量虚拟节点因哈希冲突被丢弃
// （uint32 空间的生日碰撞），对分布的影响可以忽略。
func New[V any](nodes map[string]V, opts ...Option) *Ring[V] {
	cfg := &config{
		replicas: 100,
		hashFunc: defaultHashFunc,
	}
	for _, opt := range opts {
		opt(cfg)
	}

	r := &Ring[V]{
		keys:     make([]uint32, 0, len(nodes)*cfg.replicas),
		ring:     make(map[uint32]V),
		nodeLen:  len(nodes),
		hashFunc: cfg.hashFunc,
	}

	if len(nodes) == 0 {
		return r
	}

	// 收集并排序 node keys，确保相同输入产生相同结果
	nodeKeys := make([]string, 0, len(nodes))
	for k := range nodes {
		nodeKeys = append(nodeKeys, k)
	}
	sort.Strings(nodeKeys)

	// 为每个节点创建虚拟节点
	for _, nodeKey := range nodeKeys {
		node := nodes[nodeKey]
		for i := 0; i < cfg.replicas; i++ {
			virtualKey := nodeKey + "#" + strconv.Itoa(i)
			hash := cfg.hashFunc([]byte(virtualKey))
			// 处理哈希冲突：跳过已存在的哈希值
			if _, exists := r.ring[hash]; !exists {
				r.keys = append(r.keys, hash)
				r.ring[hash] = node
			}
		}
	}

	sort.Slice(r.keys, func(i, j int) bool {
		return r.keys[i] < r.keys[j]
	})

	return r
}

// Get 返回 key 顺时针方向遇到的第一个节点。
//
// ok 为 false **只**代表环上没有任何节点；只要环非空就一定命中，
// 因此不能用它来判断"节点是否健康"——健康检查得在外层做，
// 或者在成员变化时重建一个不含故障节点的新环。
//
// 复杂度 O(log N)，N = 虚拟节点总数。默认配置并发安全；使用自定义 HashFunc 时，
// 并发安全性还取决于该函数是否满足 HashFunc 契约。
func (r *Ring[V]) Get(key string) (V, bool) {
	var zero V
	if len(r.keys) == 0 {
		return zero, false
	}

	hash := r.hashFunc([]byte(key))

	// 二分查找第一个 >= hash 的位置
	idx := sort.Search(len(r.keys), func(i int) bool {
		return r.keys[i] >= hash
	})

	// 如果超出末尾，回绕到第一个节点
	if idx == len(r.keys) {
		idx = 0
	}

	return r.ring[r.keys[idx]], true
}

// Len 返回构造时传入的真实节点数，不是虚拟节点数，也不受哈希冲突丢弃的影响。
func (r *Ring[V]) Len() int {
	return r.nodeLen
}
