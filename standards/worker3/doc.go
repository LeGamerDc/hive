// Package worker3 是 provider.WorkerManagerI 的一个标准实现：每个对象一个 goroutine 串行执行，
// 一个 manager 循环负责迁移、停机、Tick、淘汰与卡死探测的决策。
// 设计（执行模型、状态机、不变量、已知限制）见本目录的 README.md；这里只讲怎么用。
//
// # 接入
//
// 在 dispatcher.WithWorkerManagerCreator 中构造：
//
//	func(factory core.ManagedObjectFactory) provider.WorkerManagerI {
//	    return worker3.New(factory, func(c *worker3.Config) {
//	        c.TickDuration = time.Minute // 只写需要改的字段，其余取 Defaults()
//	    })
//	}
//
// 全部使用默认值时直接 worker3.New(factory)。各配置项的含义与默认值见 Config。
//
// # 投递
//
// Dispatch、TryDispatch 与 IterateShard 的任务进入同一个 FIFO。QueueSize 只限制业务任务
// （Dispatch / TryDispatch），满时返回 core.ErrObjectBusy；IterateShard 的维护任务不计入、不因满被拒。
// 入队返回 nil 的任务恰好被调用一次：正常执行，或在对象关闭、被 Kill、Init 失败时以 err != nil 调用——
// 此时传入的对象可能为 nil，任务必须先检查 err 并立即返回，不得阻塞。入队返回错误的任务不会被调用。
//
// 对象开始关闭（halting）后，Dispatch 返回可重试的 core.ErrHalting；TryDispatch 在封口之前仍然入队，
// 用来接收 stream 的尾部消息。在回调里给同一个对象追加后续工作、且希望它在关闭期间仍能执行时，用 TryDispatch。
//
// TryExecute 在调用方 goroutine 上立即执行，与对象的 worker 并发，只适合严格只读的任务。
// 它只返回 nil（已执行）或 core.ErrObjectNotExist（未执行）；任务的 panic 原样传播给调用方。
//
// # 关闭
//
// 关闭的来源有：Kick、迁移（CheckAndKickObjects）、空闲淘汰、Stop，以及业务在 RPC 或 Tick 中返回
// core.CloseObject 请求的主动关闭。它们都走同一条流水线：BeginDestroy（至多等 BeginDestroyTimeout）→
// 排空已接收的任务 → 等在途的 TryExecute 返回 → 取得 Destroy 名额 → Destroy。
// 同时处于 Destroy 中的对象数不超过 DestroyConcurrency；批量关闭的排空速率是
// DestroyConcurrency / 单次 Destroy 耗时，按业务的 Destroy 耗时与可接受的交接时间调整。
//
// Stop 登记所有对象的关闭后返回；WaitStop 等它们全部销毁，连续 StopStallTimeout 没有进展
// （或超过 StopWaitMax）就带着剩余对象返回，并在日志里列出它们各自卡在哪一步。
//
// # Init 退避
//
// 默认情况下 Init 失败后的下一个请求会立即重新 Init。在覆盖函数里设置 Config.InitBackoff 可以让失败的 key
// 在一段时间内直接返回上一次的 Init 错误：
//
//	c.InitBackoff = func(key core.ObjectKey, failures int, err error) time.Duration {
//	    if failures <= 3 {
//	        return 0 // 前三次立即重试，但仍然计数
//	    }
//	    return min(time.Duration(failures)*time.Second, time.Minute)
//	}
//
// failures 是该 key 在本节点连续失败的次数（含本次）。Kick 或 Kill 一个退避中的 key 会结束本次退避。
// 路由类错误（ErrWrongNode / ErrWrongFlag / ErrRetry）从不触发退避。失败记录没有数量上限：
// 随机 key 的流量需要在业务前侧拒绝。
//
// # Kill
//
// Kill 是对象卡死时的最后手段。对象正被业务代码拖住（执行任务、Tick，或在等一个不返回的 TryExecute）时，
// Kill 在调用方 goroutine 上直接完成 Destroy(core.ForceKill) 并摘除对象，不等待任何任务行为，
// 也不占 Destroy 名额；其他情况下只登记请求，由 worker 在下一次检查时销毁。
// 调用方必须确认被接手的回调确实已经卡住：框架只保证自身状态无竞争，
// 业务的 Destroy 可能与卡住的回调、在途的 TryExecute 并发读写业务数据。
// 卡在 Init 或 Destroy 中的对象无法被 Kill 解救。
//
// # 卡死探测
//
// 同一个步骤（Init、一次任务、Tick、BeginDestroy、等 TryExecute、Destroy）持续执行超过 StuckThreshold 时，
// 记 hive_worker_stuck_total 并打 Warn 日志，带对象的 key 与卡住的接口（哪个 RPC、哪种 stream 回调等）。
// 框架只告警，不会自动 Kill：是否真的卡死、要不要 Kill 由人判断。
//
// # 其他约束
//
// 回调不得调用 runtime.Goexit（包括在 worker goroutine 上执行 t.FailNow）：goroutine 会直接消失，
// 对象留在表中无人执行。ObjectKey.Namespace 不得包含冒号。
package worker3
