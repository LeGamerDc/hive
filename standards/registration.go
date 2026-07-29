package standards

import (
	"context"

	"github.com/legamerdc/hive/provider"
	"github.com/legamerdc/hive/standards/naming"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// EtcdNodeRegistry 基于 etcd 的节点注册实现
// 封装 naming.EtcdRegistry，具化类型参数为 provider.NodeEntryI
type EtcdNodeRegistry struct {
	inner naming.RegistryI[provider.NodeEntryI]
}

// NewEtcdNodeRegistry 创建基于 etcd 的节点注册
//
// 参数:
//   - cli: etcd 客户端
//
// 示例:
//
//	registry := standards.NewEtcdNodeRegistry(etcdClient)
//	reg, err := registry.Register(ctx, myNode, naming.WithTTL(10))
func NewEtcdNodeRegistry(cli *clientv3.Client) *EtcdNodeRegistry {
	inner := naming.NewEtcdRegistry[provider.NodeEntryI](cli)
	return &EtcdNodeRegistry{inner: inner}
}

// Register 注册一个节点
//
// 参数:
//   - ctx: 上下文，取消时停止注册
//   - node: 节点信息
//   - opts: 可选的注册配置选项（如 TTL、重试策略）
//
// 返回:
//   - Registration: 活跃的注册句柄，用于更新、停止注册
//   - error: 如果 key 已存在（其他进程注册），返回 naming.ErrAlreadyRegistered
//
// 示例:
//
//	reg, err := registry.Register(ctx, myNode,
//	    naming.WithTTL(10),
//	    naming.WithRetry(naming.RegisterRetryPolicy{
//	        Backoff:     naming.DefaultRegisterBackoff,
//	        MaxAttempts: 5,
//	    }),
//	)
//	if err != nil {
//	    if errors.Is(err, naming.ErrAlreadyRegistered) {
//	        log.Fatal("node already registered by another process")
//	    }
//	    return err
//	}
//	defer reg.Stop()
func (r *EtcdNodeRegistry) Register(
	ctx context.Context,
	node provider.NodeEntryI,
	opts ...naming.RegisterOption,
) (naming.Registration[provider.NodeEntryI], error) {
	return r.inner.Register(ctx, node, opts...)
}

// NodeRegistration 是 naming.Registration[provider.NodeEntryI] 的别名
// 提供更清晰的类型名称
type NodeRegistration = naming.Registration[provider.NodeEntryI]
