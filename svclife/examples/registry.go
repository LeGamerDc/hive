// Package examples 演示 svclife 的各类典型用法。
//
// 每个文件以使用场景命名，可单独阅读；示例间互不依赖。
// 示例均导出工厂函数而非直接包含 etcd/数据库依赖，
// 方便测试时注入 fake 实现，避免包级全局副作用。
package examples

import (
	"context"
	"time"

	"github.com/legamerdc/hive/provider"
	"github.com/legamerdc/hive/standards/naming"
	"github.com/legamerdc/hive/svclife"
)

// Registry 返回服务注册组件的 svclife init 函数，演示
// 「BeforeStop 准备停止 + AfterStop 跨停止边界收尾」模式。
//
// 各阶段职责：
//   - Start：调用 reg.Register 把本节点注册到注册中心，持有续约句柄（registration）。
//   - BeforeStop：先把 entry 标记为「迁移中」（SetMigrating），再 Update 到注册中心。
//     此时被依赖的 grpc-server 尚未停止，上游负载均衡可趁此期间把流量迁走。
//   - AfterStop：待所有 Stop 完成后，触发 registration.Stop() 撤销租约，
//     并 select 等待 Done/ctx.Done()，确保能响应 AfterStopTimeout 而不永久阻塞。
//
// 执行时序（假设 DependsOn("grpc-server")，逆拓扑序停止）：
//
//	grpc-server.Start → registry.Start → [运行期]
//	→ registry.BeforeStop（标记迁移）→ [全局屏障]
//	→ grpc-server.Stop（关服务）→ registry.AfterStop（撤租约）
//
// 用法（搭配真实 etcd 注册中心）：
//
//	cli, _ := clientv3.New(clientv3.Config{Endpoints: []string{"127.0.0.1:2379"}})
//	reg := standards.NewEtcdNodeRegistry(cli)
//	entry := node.New("/services/my-svc/node-1", "127.0.0.1:50051")
//	app, _ := svclife.New(
//	    svclife.WithComponent("grpc-server", initGrpcServer),
//	    svclife.WithComponent("registry", examples.Registry(reg, entry), svclife.DependsOn("grpc-server")),
//	)
//
// 测试时传入 fake 实现，无需真实 etcd（见 registry_test.go）。
func Registry(reg naming.RegistryI[provider.NodeEntryI], entry provider.NodeEntryI) func(svclife.Lifecycle) error {
	return func(lc svclife.Lifecycle) error {
		var registration naming.Registration[provider.NodeEntryI]

		// Start：注册本节点，拿到续约句柄。3s 内完成，超时触发 ctx 取消。
		lc.SetStart(func(ctx context.Context) (err error) {
			registration, err = reg.Register(ctx, entry, naming.WithTTL(15))
			return err
		}, svclife.WithHookTimeout(3*time.Second))

		// BeforeStop：标记迁移并更新注册中心，让上游趁任何 Stop 尚未开始时迁走流量。
		// Registration.Update 不接收 ctx；默认 TimeoutWait 下 deadline 只用于超时归类，不能抢占
		// 正在执行的 Update，因此具体 Registration 实现仍须保证调用有界，才能维持强屏障。
		lc.SetBeforeStop(func(_ context.Context) error {
			entry.SetMigrating()
			return registration.Update(entry)
		}, svclife.WithHookTimeout(3*time.Second))

		// AfterStop：所有 Stop 完成后彻底撤销注册，等待租约真正释放。
		// select 同时监听 Done 与 ctx.Done()，确保能响应 App 级 AfterStopTimeout，不会永久阻塞。
		lc.SetAfterStop(func(ctx context.Context) error {
			_ = registration.Stop()
			select {
			case <-registration.Done():
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}, svclife.WithHookTimeout(time.Second))

		return nil
	}
}
