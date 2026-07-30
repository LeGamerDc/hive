// Package hashring 提供一个不可变的一致性哈希环，把 key 稳定地映射到一组节点中的一个。
//
// 用法：
//
//	nodes := map[string]*Server{"10.0.0.1:8080": s1, "10.0.0.2:8080": s2}
//	ring := hashring.New(nodes)
//	srv, ok := ring.Get("user:12345") // ok == false 仅当环为空
//
// map 的 key 只用于计算节点在环上的位置，value 是查询返回的东西，两者可以毫不相关。
//
// Ring 一经 New 就完全只读，没有 Add/Remove 也没有锁，可被任意多个 goroutine 并发读取
// （自定义 HashFunc 时还取决于该函数是否满足 HashFunc 契约）。
// 成员变化的处理方式是重建整个环再原子换掉指针：
//
//	var cur atomic.Pointer[hashring.Ring[*Server]]
//	cur.Store(hashring.New(nodes)) // 成员变化时重新构建并 Store
//	srv, ok := cur.Load().Get("user:12345")
//
// 默认哈希是 fnv32a；需要更均匀的分布、或需要多套互不相关的环时用 WithHashFunc。
package hashring

import (
	"hash/fnv"
	"sort"
	"strconv"
)

// HashFunc 定义哈希函数签名，输出即环上位置，空间为 [0, 2^32)。
//
// 契约：对同一输入稳定、不修改 data、不依赖可变共享状态、无副作用、可并发重入，
// 且有足够熵和低碰撞率——碰撞的虚拟节点会被直接跳过，低熵函数可能让部分真实节点完全不可达。
// New 不会验证这些条件。
type HashFunc func(data []byte) uint32

// Ring 是一个一致性哈希环。构造完成后完全只读，可被多个 goroutine 并发使用而无需加锁
// （自定义 HashFunc 时该函数也必须并发安全）。零值不可用，必须通过 New 创建。
type Ring[V any] struct {
	keys     []uint32     // 升序的虚拟节点哈希值
	ring     map[uint32]V // 哈希值 -> 节点映射
	nodeLen  int          // 真实节点数
	hashFunc HashFunc
}

type config struct {
	replicas int
	hashFunc HashFunc
}

// Option 是 New 的配置选项。
type Option func(*config)

// WithReplicas 设置每个真实节点的虚拟节点数，默认 100；n <= 0 时忽略本选项。
//
// 调大能改善分布均匀性，但收益递减，而内存与构建耗时线性增长（实测数据见 README）。
func WithReplicas(n int) Option {
	return func(c *config) {
		if n > 0 {
			c.replicas = n
		}
	}
}

// WithHashFunc 设置自定义哈希函数，默认 fnv32a；fn 为 nil 时忽略本选项。
// fn 必须满足 HashFunc 契约。
//
// fn 同时用于虚拟节点定位和 Get 的 key 定位，换掉它会让整个环重新洗牌，只能在构造时决定。
// 常见用途是换更好的散列，或者加盐得到互不相关的多套环：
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

func defaultHashFunc(data []byte) uint32 {
	h := fnv.New32a()
	_, _ = h.Write(data) // hash.Hash.Write 契约上恒返回 nil error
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

	// 排序后再插入，保证相同输入产生完全相同的环（map 遍历顺序随机，冲突时先来的赢）
	nodeKeys := make([]string, 0, len(nodes))
	for k := range nodes {
		nodeKeys = append(nodeKeys, k)
	}
	sort.Strings(nodeKeys)

	for _, nodeKey := range nodeKeys {
		node := nodes[nodeKey]
		for i := 0; i < cfg.replicas; i++ {
			virtualKey := nodeKey + "#" + strconv.Itoa(i)
			hash := cfg.hashFunc([]byte(virtualKey))
			// 哈希冲突时跳过，不做开放寻址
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

// Get 返回 key 顺时针方向遇到的第一个节点，复杂度 O(log N)，N = 虚拟节点总数。
//
// ok 为 false 只代表环上没有任何节点：只要环非空就一定命中，所以它不能用来判断节点是否健康。
// 健康检查要在外层做，或重建一个不含故障节点的新环。
func (r *Ring[V]) Get(key string) (V, bool) {
	var zero V
	if len(r.keys) == 0 {
		return zero, false
	}

	hash := r.hashFunc([]byte(key))

	idx := sort.Search(len(r.keys), func(i int) bool {
		return r.keys[i] >= hash
	})

	// 越过环尾则回绕
	if idx == len(r.keys) {
		idx = 0
	}

	return r.ring[r.keys[idx]], true
}

// Len 返回构造时传入的真实节点数，不是虚拟节点数，也不受哈希冲突丢弃的影响。
func (r *Ring[V]) Len() int {
	return r.nodeLen
}
