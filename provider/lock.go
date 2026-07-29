// Package provider 定义 Hive 框架依赖的外部服务接口。
//
// 框架本身不实现分布式锁、节点发现和任务调度，而是通过这里的接口获取它们，
// 从而允许按部署环境替换实现：
//
//   - DistributedLockI  分布式锁，保证同一对象在集群中唯一（lock.go）
//   - NodeDiscoveryI    节点发现，提供集群成员变化通知（discovery.go）
//   - NodeEntryI        节点信息，描述一个节点的地址、注册键与迁移状态（discovery.go）
//   - WorkerManagerI    任务调度与对象生命周期管理，可插拔（worker.go）
//   - WorkerManagerCreator  延迟构造 WorkerManagerI，用于打破与 Dispatcher 的循环依赖
//
// 开箱即用的实现见 standards/：standards/lock（Redis 锁）、
// standards/sweep_lock（释放失败后台重试的锁装饰器）、standards/naming（etcd 注册与发现）、
// standards/node（NodeEntryI）、standards/worker（每对象一 goroutine 的 WorkerManagerI）。
//
// 典型用法：把实现传给 dispatcher.WithStateful 与 dispatcher.WithWorkerManagerCreator。
//
//	d, err := dispatcher.NewDispatcher(ctx,
//	    dispatcher.WithStateful(discovery, me, lock),
//	    dispatcher.WithWorkerManagerCreator(func(f core.ManagedObjectFactory) provider.WorkerManagerI {
//	        return worker.New(&worker.Config{ObjectFactory: f})
//	    }),
//	)
//
// 调用约束：自定义实现须满足各接口注释中声明的语义（尤其是 DistributedLockI 的 CAS 语义
// 与 holder 完全匹配要求），否则对象唯一性无法保证。
package provider

import "time"

// DistributedLockI 分布式锁接口
// 用于保证同一个对象在整个集群中最多只有一个实例
//
// holder 值的格式由调用方（ObjectManager）决定，接口层只负责原子存取。
// 推荐格式为 "{registerKey}_{createTimestamp}"，由 ObjectManager 的 formatHolder 函数生成。
type DistributedLockI interface {
	// Acquire 通过 CAS 语义获取锁
	// ns: 命名空间
	// objectKey: 对象标识
	// oldHolder: 期望的当前持有者值（空字符串表示期望锁未被持有）
	// newHolder: 新的持有者标识（完整值，由调用方格式化）
	// expire: 锁过期时间
	// 返回：
	//   pass: true 表示 CAS 成功（锁已获取），false 表示当前值与 oldHolder 不匹配
	//   err: 基础设施错误（如 Redis 连接失败）
	Acquire(ns, objectKey, oldHolder, newHolder string, expire time.Duration) (bool, error)

	// Release 通过 CAS 语义释放锁
	// 仅当当前持有者与 holder 完全匹配时才删除 key
	// ns: 命名空间
	// objectKey: 对象标识
	// holder: 锁持有者标识（必须与 Acquire 时传入的 newHolder 完全一致）
	// 返回：
	//   pass: true 表示 CAS 成功（锁已释放），false 表示 holder 不匹配（锁被其他持有者占用）
	//   err: 基础设施错误（如 Redis 连接失败）
	Release(ns, objectKey, holder string) (bool, error)

	// Refresh 刷新锁的过期时间（续约），仅当当前持有者与 holder 完全匹配时才续约
	// 采用 CAS 语义，避免陈旧/被分区的旧持有者续期一把已被他人抢走的锁。
	// ns: 命名空间
	// objectKey: 对象标识
	// holder: 锁持有者标识（必须与 Acquire 时传入的 newHolder 完全一致）
	// expire: 新的过期时间
	// 返回：
	//   pass: true 表示续约成功（holder 匹配），false 表示 holder 不匹配（锁已易主或不存在）
	//   err: 基础设施错误（如 Redis 连接失败）
	Refresh(ns, objectKey, holder string, expire time.Duration) (bool, error)

	// GetHolder 获取当前锁的 holder 原始值
	// ns: 命名空间
	// objectKey: 对象标识
	// 返回：
	//   holder: 原始 holder 值，空字符串表示锁未被持有
	//   err: 错误信息
	// 调用方负责解析 holder 值（如提取 registerKey 和 timestamp）
	GetHolder(ns, objectKey string) (holder string, err error)
}
