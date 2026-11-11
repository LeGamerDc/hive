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
	// 任务入队后立即返回；对象进入关闭后返回 core.ErrHalting。
	Dispatch(core.ObjectKey, core.Task) error

	// TryDispatch 尝试派发任务，仅对象已经存在时派发
	// 关闭期间、封口之前仍可入队，封口后返回 core.ErrObjectNotExist。
	TryDispatch(core.ObjectKey, core.Task) error

	// TryExecute 尝试立即执行任务（仅对象存在时）
	// 危险：绕过队列，可能导致并发问题，仅在严格只读场景使用
	// Kill 不等待在途调用，用户 Destroy 可能与 handler 并发或先于它结束。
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
	// 正在执行业务任务、维护任务、Tick 或等待 bypass 时，调用方接手并同步执行
	// Destroy(core.ForceKill)，返回时对象已销毁并摘除；其他阶段登记 kill 后返回，
	// 由 worker 在下一次检查时销毁；正在 Destroy 时无操作。
	// 危险：调用方必须确保被接手的业务回调已卡住、在 Kill 期间不会醒来。
	// Kill 不等待在途 bypass，用户 Destroy 可能与业务任务或 bypass 并发，
	// 框架不保证这些路径上的业务状态无竞争。
	// 仅应作为业务处理卡死时的最后手段，不应在 Init/Destroy 等生命周期回调卡死时使用。
	Kill(core.ObjectKey)

	// CheckAndKickObjects 检查并踢出不属于本节点的对象
	// isMe: 判断函数，入参是对象完整的 ObjectKey（Namespace、RouteKey、ObjectKey），
	// 返回 true 表示该对象仍属于本节点。框架按 RouteKey 判断归属；
	// 暴露完整的 key 是为了让同一个入口也能按 namespace 或对象做筛选。
	// isMe 在 WorkerManager 的扫描中被调用，必须快速返回、不得回调 WorkerManager。
	// 返回时只保证已登记关闭，不等待 Destroy 完成。
	CheckAndKickObjects(isMe func(key core.ObjectKey) bool)

	// Stop 建立准入屏障并登记关闭后返回，不等待对象销毁；可重复调用。
	Stop()

	// WaitStop 有界地等待所有对象销毁；可重复调用。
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
	// fn: 遍历函数，key 是当前对象的 ObjectKey，可据此筛选、只给需要的对象派发；
	// dispatch 向当前对象派发任务（在 task 内访问对象，避免死锁），返回 true 停止遍历
	// dispatch 不得保存到回调之外。任务投递到普通队列，不受 QueueSize 限制，
	// 只用于低频维护任务；封口后返回 core.ErrObjectNotExist。
	IterateShard(shard int, fn func(key core.ObjectKey, dispatch func(core.Task) error) bool)
}
