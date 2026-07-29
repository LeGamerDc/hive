package provider

import "github.com/legamerdc/hive/core"

// WorkerManagerCreator 创建 WorkerManager 的工厂函数
// 用于解决 Dispatcher 和 WorkerManager 之间的循环依赖
// Dispatcher 会在创建完成后调用此函数，将自己作为 ManagedObjectFactory 传入
type WorkerManagerCreator func(factory core.ManagedObjectFactory) WorkerManagerI

// WorkerManagerI Worker 管理器接口
// 管理 Object 实例的可插拔组件，用户可提供自定义实现
type WorkerManagerI interface {
	// ===== 任务派发 =====

	// Dispatch 派发任务到对象，对象不存在时会创建
	// 任务入队后立即返回
	Dispatch(core.ObjectKey, core.Task) error

	// TryDispatch 尝试派发任务，仅对象已经存在时派发
	TryDispatch(core.ObjectKey, core.Task) error

	// TryExecute 尝试立即执行任务（仅对象存在时）
	// 危险：绕过队列，可能导致并发问题，仅在严格只读场景使用
	TryExecute(core.ObjectKey, core.Task) error

	// ===== 生命周期控制 =====

	// Tick 触发指定分片的 tick
	// shard: 分片索引
	// round: tick 轮次
	Tick(shard int, round int64)

	// Kick 踢出指定对象
	// keys: 对象的 WorkerKey 列表
	// reason: 踢出原因
	Kick(keys []string, reason core.CloseReason)

	// Kill 强制杀死对象（用于对象卡死时）。
	// 危险：该接口会绕过 worker 正常串行生命周期，直接移除 worker 并触发 Destroy(core.ForceKill)。
	// 仅应作为业务处理卡死时的最后手段，不应在 Init/Destroy 等生命周期回调卡死时使用。
	Kill(core.ObjectKey)

	// CheckAndKickObjects 检查并踢出不属于本节点的对象
	// isMe: 判断函数，返回 true 表示 routeKey 属于本节点
	CheckAndKickObjects(isMe func(routeKey string) bool)

	// Stop 开始关闭流程
	Stop()

	// WaitStop 等待所有对象关闭完成
	WaitStop()

	// ===== 查询接口 =====

	// Exist 检查对象是否存在
	Exist(core.ObjectKey) bool

	// Shards 返回分片数量
	Shards() int

	// Count 返回当前对象数量
	Count() int64

	// ===== 遍历接口 =====

	// IterateShard 遍历指定分片的对象
	// shard: 分片索引
	// fn: 遍历函数，dispatch 向当前对象派发任务（在 task 内访问对象，避免死锁），返回 true 停止遍历
	IterateShard(shard int, fn func(dispatch func(core.Task) error) bool)
}
