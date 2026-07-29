// Package tests provides common test utilities for hive tests.
package tests

import (
	"context"
	"time"

	"github.com/legamerdc/hive/provider"
	"github.com/legamerdc/hive/standards"
	"github.com/legamerdc/hive/standards/naming"
	"github.com/legamerdc/hive/standards/node"

	clientv3 "go.etcd.io/etcd/client/v3"
)

const (
	// DefaultEtcdAddr 默认 etcd 地址
	DefaultEtcdAddr = "127.0.0.1:2379"

	// IntegrationWatchPrefix 集成测试的 etcd watch 前缀
	IntegrationWatchPrefix = "/hive-integration-test/"

	// BenchmarkWatchPrefix 基准测试的 etcd watch 前缀
	BenchmarkWatchPrefix = "/hive-benchmark-test/"

	// DefaultRegisterTTL 默认注册 TTL（秒）
	DefaultRegisterTTL = 10
)

// NewEtcdClient 创建 etcd 客户端
func NewEtcdClient(addr string) (*clientv3.Client, error) {
	if addr == "" {
		addr = DefaultEtcdAddr
	}
	return clientv3.New(clientv3.Config{
		Endpoints:   []string{addr},
		DialTimeout: 5 * time.Second,
	})
}

// CleanupEtcdPrefix 清理指定前缀下的所有 key
func CleanupEtcdPrefix(cli *clientv3.Client, prefix string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := cli.Delete(ctx, prefix, clientv3.WithPrefix())
	return err
}

// nodeUnmarshaller 节点反序列化函数，用于 EtcdNodeDiscovery
// 签名符合 naming.Unmarshaller[provider.NodeEntryI]
func nodeUnmarshaller(k, v string) provider.NodeEntryI {
	n, err := node.Unmarshal([]byte(v))
	if err != nil {
		return nil
	}
	return n
}

// EtcdTestEnv etcd 测试环境辅助结构
type EtcdTestEnv struct {
	Client        *clientv3.Client
	Discovery     *standards.EtcdNodeDiscovery
	Registry      *standards.EtcdNodeRegistry
	WatchPrefix   string
	registrations map[string]naming.Registration[provider.NodeEntryI] // nodeKey -> registration
}

// NewEtcdTestEnv 创建 etcd 测试环境
func NewEtcdTestEnv(addr, watchPrefix string) (*EtcdTestEnv, error) {
	cli, err := NewEtcdClient(addr)
	if err != nil {
		return nil, err
	}

	// 测试连接
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err = cli.Status(ctx, cli.Endpoints()[0])
	if err != nil {
		_ = cli.Close()
		return nil, err
	}

	// 创建 discovery 和 registry
	discovery := standards.NewEtcdNodeDiscovery(cli, watchPrefix, nodeUnmarshaller)
	registry := standards.NewEtcdNodeRegistry(cli)

	return &EtcdTestEnv{
		Client:        cli,
		Discovery:     discovery,
		Registry:      registry,
		WatchPrefix:   watchPrefix,
		registrations: make(map[string]naming.Registration[provider.NodeEntryI]),
	}, nil
}

// RegisterNode 注册节点
// 注意：节点的 RegisterKey() 应该包含完整的 etcd key 路径（包含 prefix）
func (e *EtcdTestEnv) RegisterNode(ctx context.Context, n *node.Node) error {
	reg, err := e.Registry.Register(ctx, n,
		naming.WithTTL(DefaultRegisterTTL),
	)
	if err != nil {
		return err
	}
	e.registrations[n.RegisterKey()] = reg
	return nil
}

// NewNodeWithPrefix 创建带有 prefix 的节点
// key 将被设置为 prefix + nodeKey（如 "/hive-integration-test/test-node-0"）
func (e *EtcdTestEnv) NewNodeWithPrefix(nodeKey, addr string) *node.Node {
	return node.New(e.WatchPrefix+nodeKey, addr)
}

// UnregisterNode 注销节点
func (e *EtcdTestEnv) UnregisterNode(nodeKey string) {
	if reg, ok := e.registrations[nodeKey]; ok {
		_ = reg.Stop()
		delete(e.registrations, nodeKey)
	}
}

// UpdateNode 更新节点信息（例如设置迁移状态）
func (e *EtcdTestEnv) UpdateNode(n *node.Node) error {
	if reg, ok := e.registrations[n.RegisterKey()]; ok {
		return reg.Update(n)
	}
	return nil
}

// Cleanup 清理测试环境
func (e *EtcdTestEnv) Cleanup() {
	// 停止所有注册
	for _, reg := range e.registrations {
		_ = reg.Stop()
	}
	e.registrations = make(map[string]naming.Registration[provider.NodeEntryI])

	// 停止 discovery
	if e.Discovery != nil {
		e.Discovery.Stop()
	}

	// 等待 etcd 操作完成
	// naming 库的 Registration.Stop() 内部会调用 LeaseRevoke，
	// etcd client v3 有重试机制，需要等待这些重试操作完成后再关闭客户端，
	// 否则会产生大量 "grpc: the client connection is closing" 警告日志
	time.Sleep(100 * time.Millisecond)

	// 清理 etcd 中的测试数据
	if e.Client != nil {
		_ = CleanupEtcdPrefix(e.Client, e.WatchPrefix)
		_ = e.Client.Close()
	}
}

// CopyDiscovery 创建一个新的 Discovery 实例（共享配置，独立状态）
// 用于多个组件需要独立的 discovery 实例时
func (e *EtcdTestEnv) CopyDiscovery() *standards.EtcdNodeDiscovery {
	return e.Discovery.Copy().(*standards.EtcdNodeDiscovery)
}
