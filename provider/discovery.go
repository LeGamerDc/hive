package provider

import (
	"context"
)

// NodeEntryI 节点信息接口
// 表示集群中的一个节点
// 继承 naming.Entry 接口
type NodeEntryI interface {
	// RegisterKey 返回 etcd key，注册后不可改变：Registration 与 key 一对一绑定，
	// Update 传入的 Entry 若 key 不同会返回 ErrKeyMismatch。
	RegisterKey() string
	// RegisterValue 返回写入 etcd 的 value，编码方式由使用方决定（常见为 JSON）。
	RegisterValue() string
	// naming.Entry // 继承 RegisterKey() 和 RegisterValue()

	// GrpcAddr 获取 gRPC 地址
	// 返回格式为 "host:port"
	GrpcAddr() string

	// IsMigrating 是否处于迁移状态
	// 迁移中的节点不会加入一致性哈希环
	IsMigrating() bool

	// SetMigrating 设置为迁移状态
	// 调用后 IsMigrating() 返回 true
	SetMigrating()

	// CreateTimestamp 获取创建时间戳（Unix 秒）
	// 用于判断节点是否突然死亡
	CreateTimestamp() int64

	// Clone 克隆节点信息
	// 返回一个独立的副本
	Clone() NodeEntryI
}

// NodeIDI 节点 ID 接口
// 用于 picker 按逻辑 ID 选择特定节点。未实现此接口时，picker 使用
// RegisterKey 作为 host ID。非 Migrating 节点的 host ID 应唯一。
type NodeIDI interface {
	ID() string
}

// NodeWeightI optionally advertises relative hash-ring capacity. A missing
// implementation or zero weight means one. Publish a fresh discovery snapshot
// when changing weight; all clients and servers must see the same value.
type NodeWeightI interface {
	HashWeight() uint32
}

// NodeWeight returns normalized capacity for a discovered node.
func NodeWeight(node NodeEntryI) uint32 {
	if weighted, ok := node.(NodeWeightI); ok {
		if weight := weighted.HashWeight(); weight != 0 {
			return weight
		}
	}
	return 1
}

// NodeDiscoveryI 节点发现接口
// 用于监听集群中节点的变化
// 接口设计与 naming.DiscoveryI[NodeEntryI] 对齐
type NodeDiscoveryI interface {
	// Watch 开始监听节点变化
	// 只能调用一次，重复调用返回 naming.ErrAlreadyWatching
	// ctx 取消或 Stop() 调用时停止
	// 返回：
	//   hosts: 当前节点列表
	//   updates: 节点变更通道，每次变更会发送完整的节点列表
	//   err: 错误信息
	Watch(ctx context.Context) (hosts []NodeEntryI, updates <-chan []NodeEntryI, err error)

	Copy() NodeDiscoveryI
	// Stop 停止监听
	// 调用后 updates 通道会被关闭
	Stop()
}
