// Package standards provides standard implementations for hive interfaces.
package standards

import (
	"context"

	"github.com/legamerdc/hive/provider"
	"github.com/legamerdc/hive/standards/naming"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// EtcdNodeDiscovery 基于 etcd 的节点发现实现
// 封装 naming.EtcdDiscovery，具化类型参数为 provider.NodeEntryI
type EtcdNodeDiscovery struct {
	inner naming.DiscoveryI[provider.NodeEntryI]
}

// NewEtcdNodeDiscovery 创建基于 etcd 的节点发现
//
// 参数:
//   - cli: etcd 客户端
//   - watchPrefix: 监听的 key 前缀
//   - unmarshaller: 将 etcd 的 key/value 转换为 NodeEntryI，解析失败时返回 nil
//   - opts: 可选的 Discovery 配置选项
//
// ⚠️ watchPrefix 约束：不同服务的前缀**不能互为前缀**（例如 "/svc/a/" 与 "/svc/ab/"）。
// etcd 按前缀匹配，互为前缀会让一个服务发现到另一个服务的节点。
// 建议统一以分隔符结尾，如 "/services/my-service/"。
//
// 示例:
//
//	discovery := standards.NewEtcdNodeDiscovery(
//	    etcdClient,
//	    "/services/my-service/",
//	    func(k, v string) provider.NodeEntryI {
//	        n, err := node.Unmarshal([]byte(v))
//	        if err != nil {
//	            return nil
//	        }
//	        return n
//	    },
//	)
func NewEtcdNodeDiscovery(
	cli *clientv3.Client,
	watchPrefix string,
	unmarshaller naming.Unmarshaller[provider.NodeEntryI],
	opts ...naming.DiscoveryOption,
) *EtcdNodeDiscovery {
	inner := naming.NewEtcdDiscovery(cli, watchPrefix, unmarshaller, opts...)
	return &EtcdNodeDiscovery{inner: inner}
}

// Watch 开始监听节点变化
// 实现 provider.NodeDiscoveryI 接口
func (d *EtcdNodeDiscovery) Watch(ctx context.Context) ([]provider.NodeEntryI, <-chan []provider.NodeEntryI, error) {
	return d.inner.Watch(ctx)
}

// Stop 停止监听
// 实现 provider.NodeDiscoveryI 接口
func (d *EtcdNodeDiscovery) Stop() {
	d.inner.Stop()
}

// Err 返回最后一次重试时的错误
func (d *EtcdNodeDiscovery) Err() error {
	return d.inner.Err()
}

// Copy 创建一个新的实例（共享配置，独立状态）
func (d *EtcdNodeDiscovery) Copy() provider.NodeDiscoveryI {
	return &EtcdNodeDiscovery{inner: d.inner.Copy()}
}

var _ provider.NodeDiscoveryI = (*EtcdNodeDiscovery)(nil)
