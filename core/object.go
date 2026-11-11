// Package core 定义 Hive 框架的核心接口、类型与错误。
//
// 它是框架最底层的包，只依赖标准库与 gRPC；所有其他包（dispatcher、stream、middleware、
// standards 等）都围绕这里的接口协作。业务方一般只需关心三组东西：
//
//   - 要实现的接口：ObjectI（业务对象）、ObjectInitI（对象工厂）、
//     ObjectStreamHandler（stream 消息处理）
//   - 要传递的类型：ObjectKey（(Namespace, RouteKey, ObjectKey) 三元组）、
//     Task（在对象 worker goroutine 内执行的回调）
//   - 要识别的错误：ErrObjectNotExist、ErrHalting 等，用 IsRetryableError 判断可重试性
//
// 典型用法：实现 ObjectInitI 返回自己的 ObjectI，交给 dispatcher.WithObjectInit。
//
//	type creator struct{}
//
//	func (creator) InitObject(ns, objectKey string) (core.ObjectI, error) {
//	    return &Player{id: objectKey}, nil
//	}
//
//	func (p *Player) Tick(tickCount, nowMilli int64) error { p.save(); return nil }
//	func (p *Player) OnConnect(ss core.ServerStream) core.ObjectStreamHandler { ... }
//	func (p *Player) Destroy(ns, objectKey string, reason core.CloseReason) error { ... }
//
// 调用约束：
//
//   - 正常生命周期回调在该对象的 worker goroutine 内串行执行，不得长时间阻塞。
//     Kill 是例外：Destroy 可能与卡住的任务、在途的 bypass 并发，业务状态需自行保护。
//   - Destroy 在每个对象生命周期至多调用一次，框架不重试；error 与 panic 只记日志，
//     不影响锁释放与后续流程，重试与兜底由业务内部处理。
//   - ObjectStreamHandler.Disconnect 不保证被调用（对象整体拆除时会跳过），
//     必须释放的资源要在 ObjectI.Destroy 中兜底。
//   - ObjectKey 的 RouteKey 一旦确定不可更改，否则会破坏路由一致性。
package core

import "context"

// CloseReason 关闭原因
type CloseReason int

const (
	// Migrating 扩缩容或停机引起的迁移关闭
	Migrating CloseReason = iota

	// IdleKick 被淘汰策略踢出
	IdleKick

	// ForceKill 被运维命令强制杀死
	ForceKill

	// Shutdown 节点停机导致的关闭
	Shutdown

	// Requested 业务或调用方主动请求关闭
	Requested
)

// String 返回关闭原因的字符串表示
func (r CloseReason) String() string {
	switch r {
	case Migrating:
		return "migrating"
	case IdleKick:
		return "idle_kick"
	case ForceKill:
		return "force_kill"
	case Shutdown:
		return "shutdown"
	case Requested:
		return "requested"
	default:
		return "unknown"
	}
}

// ObjectInitI 对象创建器接口
type ObjectInitI interface {
	// InitObject 创建对象实例
	// ns: 命名空间
	// objectKey: 对象标识
	InitObject(ns, objectKey string) (ObjectI, error)
}

type ObjectStreamHandler interface {
	Handle(ctx context.Context, api int32, data []byte)

	// Disconnect 在该 stream 连接断开时调用。
	//
	// 注意：不保证一定被调用。当 Object 正在销毁时（例如迁移、空闲驱逐或节点关闭
	// 触发的两段式关闭），Object 的 Destroy 可能先于本连接的 Disconnect 到来并整体
	// 拆除 Object，此时 Disconnect 将被跳过。
	// 因此，任何必须释放的资源都应在 ObjectI.Destroy 中兜底清理，而不是只依赖 Disconnect。
	Disconnect()
}

// ObjectI 对象核心接口
// 用户需要实现此接口来定义业务对象的行为
type ObjectI interface {
	// Destroy 对象销毁时调用
	// 每个对象生命周期至多调用一次，框架不重试；error 与 panic 只记日志，
	// 不影响锁释放与后续流程，重试与兜底由业务内部处理。
	// Kill 时可能与卡住的任务、在途的 bypass 并发调用，业务状态需自行保护。
	// ns: 命名空间
	// objectKey: 对象标识
	// reason: 销毁原因
	Destroy(ns, objectKey string, reason CloseReason) error

	// Tick 周期性唤醒
	// 在 Tick 中可以执行定期任务，如定期存盘
	// 返回 CloseObject(result) 请求关闭，result 为 nil 表示成功；
	// 还原后的非 nil 结果与普通错误只记 Warn。
	// 关闭请求是否被执行取决于 WorkerManager 是否消费 CloseRequested。
	// tickCount: 第几次 tick（从 0 开始）
	// nowMilli: 当前时间戳（毫秒）
	Tick(tickCount int64, nowMilli int64) error

	// OnConnect 有新的 stream 连接时调用
	// ss: 该连接的 ServerStream，可在 Handle 中用 ss.Send 同步向 client 回传消息
	// 返回的 ObjectStreamHandler 用于处理该连接的后续消息，返回 nil 表示不处理
	OnConnect(ss ServerStream) ObjectStreamHandler
}
