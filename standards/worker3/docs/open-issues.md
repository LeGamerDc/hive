# 遗留问题（worker3 重构范围之外）

> 2026-11-10 按用户要求建立。这里记录在 worker3 设计过程中发现、但**不属于 worker 重构本身**的问题：worker 重构完成后再逐项讨论处理。
> 每一项都判断了它与 worker 重构的相关性；相关性高的已经提前纳入本轮（design.md §13），在这里只留结论。
> 编号 `C8`、`D8` 等指 [findings.md](findings.md)，`§` 指 [design.md](design.md)。

## 1. 判断标准

一个问题是否要随 worker 重构一起处理，看三件事：

1. **worker3 的不变量是否以它为前提**——不修它，worker3 写下的保证只是有条件地成立。
2. **以后再修是否要回头改 worker3 的核心结构或它依赖的接口**——要改的话，现在定比以后改便宜。
3. **修复是否落在本轮已经要改的代码里**——顺手且不扩大改动面。

三条里占两条算相关性高，提前处理；只占「以后要给 worker 加一个纯增量的入口」这类算中等，记录落点后遗留；与 worker 无关的算低。

## 2. 总览

| # | 问题 | 来源 | 相关性 | 处置 |
|---|------|------|--------|------|
| O1 | `BeginDestroy` 同步发送 HALTING，可能被对端流控阻塞 | C9、review-1103 M2 | **高** | **提前处理**（§6.5、§13） |
| O2 | 旧 stream token 在重建后的对象上执行 | C10、review-1103 M1 | **高** | **提前处理**（用户 2026-11-10 确认，§13） |
| O3 | stream 入站消息在业务队列满时被丢弃 | C8 | 中 | 遗留；worker 侧只需一个增量入口 |
| O4 | 锁丢失 / 续锁失败没有生命周期反馈 | review-1103 P4 | 中 | 遗留；落点已预留 |
| O5 | 封口之后与停机期间不再续锁 | §12.8 | 中 | 遗留 |
| O6 | 批量关闭与客户端重试预算 | C13、C20 | 中 | 遗留；先靠容量规划 |
| O7 | CONNECTED 晚于 HALTING 发出，HALTING 被客户端丢弃 | C15 | **高**（因 O1 而变） | **提前处理**（§13） |
| O8 | EOF 之后尾部消息的回复发不出去 | C16 | 低 | 遗留 |
| O9 | Init 无法取消 | C11 | 低 | 遗留 |
| O10 | 根 README 的两处表述与实现不符 | C19、§6.5 | — | 随 worker3 落地改文档 |
| O11 | halting 之前入队的 cast 在 halting 中被静默丢弃 | C21 | 低 | 遗留 |
| O12 | 只有服务端推送的 stream 不算「活跃」，对象会被空闲淘汰 | 评审时的观察 | 低 | 遗留 |
| O13 | Connect 排队期间客户端断开，任务仍会执行并登记一条已结束的 stream | 评审时的观察，**未验证** | 低 | 遗留；先验证 |
| O14 | `WorkerManagerI` 接口偏宽 | C12 | 低 | 遗留 |

## 3. 提前处理的三项

### O1 `BeginDestroy` 同步发送 HALTING

- **现象**：`ManagedObject.BeginDestroy` 在 worker goroutine 上逐条调用 `ss.Halting()`，这是一次 gRPC 发送，对端不读或流控窗口耗尽时会阻塞；
  `BeginDestroyTimeout` 的 ctx 只约束之后的等待，不约束这次发送（`dispatcher/managed_object.go:131-134`、`stream/server.go:141-148`）。
- **为什么相关性高**：
  1. worker3 的 G4 / INV-8「halting 有截止点」以 `BeginDestroy` 不阻塞为前提，不修它这条保证是有条件的。
  2. `BeginDestroy` 是不可接手的生命周期步骤，卡在里面的对象 Kill 也救不了。用户对 Q14 的要求是「Kill 不能被任务行为阻塞」；这里的阻塞甚至不是业务行为，
     而是**对端**的行为——一个不读数据的客户端就能让对象既关不掉也杀不掉。
  3. 本轮本来就要改这个函数（在 `ManagedObject.mu` 内取 stream 快照、出锁后再做别的）。
- **做法**：`BeginDestroy` 在锁内取 stream 列表的快照后立即返回 `done`；HALTING 由后台 goroutine 依次发送（每次发送单独 recover）；`done` 由另一处
  「全部 `RecvDone` 或 ctx 结束」的等待关闭，与发送是否返回无关。`ManagedObjectI.BeginDestroy` 的注释写明必须立即返回。
- **后台发送怎么退出**：被流控阻塞的发送要等该 stream 的 RPC 结束才返回（D11）。RPC 的结束由 `Destroy` 的 `ss.Close()` 触发——它取消的是派生 ctx，
  要靠 stream server 的 RPC goroutine 走到 `<-ctx.Done()` 才真正结束 RPC。若那个 goroutine 此时正卡在自动发送 CONNECTED 上（与后台的 HALTING 争同一把发送锁），
  RPC 就结束不了。所以这条退出链以 **O7 的修复**（确认先于登记）为前提：两项必须一起做。实现时用真实的 gRPC 流控场景测试，不能只用「Close 主动放行」的替身。
- **留下的限制**：同一个对象有多条 stream 时，前一条的发送被阻塞会推迟后面几条的 HALTING（它们的客户端要到期限才被动断开）。每条 stream 各用一个 goroutine 可以消除，
  代价是停机时 goroutine 数翻倍；先不做，观察 `hive_object_halting_timeout_total`。

### O2 旧 stream token

- **现象**：streamToken 只记 key 与旧对象的 handler。对象销毁并在同 key 上重建后，旧连接迟到的 Handle / Disconnect 会被投到**新** worker，在其中调用**旧**对象的 handler
  （`dispatcher/stream_connector.go:22-26`、`:75`、`:94`）。
- **为什么相关性高**：worker3 的 G3 保证「新实例只在旧实例 Destroy 返回后创建」，但它按 key 投递、分不清代次；不修这一处，旧对象的代码仍会在新对象的串行上下文里运行，
  G1 的「同一对象的回调串行」被旧对象穿透。修复只在 dispatcher 内十余行，不涉及 worker 结构。
- **做法**：token 记下建立连接时的 `*ManagedObject`，任务执行时比对身份，不一致就丢弃。

### O7 CONNECTED 晚于 HALTING

- **现象**：CONNECTED 由 stream server 在 `connector.Connect` 返回**之后**自动发送；Connect 任务一结束，worker 就可能处理关闭并发出 HALTING。
  客户端丢弃 CONNECTED 之前的所有消息，HALTING 随之丢失，客户端不会 CloseSend，halting 只能等到期限（`stream/server.go:241-244`）。
- **为什么相关性变高**：单看它只影响「连接刚建立就关闭」的窗口，本来判为低。但 O1 把 HALTING 挪到后台之后，同一个窗口里 RPC goroutine 的自动确认会与后台的 HALTING
  争发送锁，`Destroy` 关闭 stream 也结束不了 RPC，后台 goroutine 永久泄漏（codex 第 10 轮 A3）。O1 的退出保证以它为前提。
- **做法**：Connect 任务在 `OnConnect` 返回后自己调用 `ss.ConfirmConnected(nil)`（业务已确认过时它什么也不发），随后连接仍然有效（`ss.Context()` 未结束）才 `RegisterStream`，否则不登记。
  只改 dispatcher，用的是 `stream` 的公开方法。连接的首条小消息不会被流控阻塞。顺带收窄了 O13：已经结束的连接不会再被登记。
- **留下的约束**：业务若在 `OnConnect` 里自行确认，必须同步完成（写进 `ConfirmConnected` 的注释）。确认状态在发送之前就置位，
  业务把确认交给另一个 goroutine 并提前返回时，框架的调用只会得到「已调用」，HALTING 仍可能抢先。若要彻底堵住，需要 `stream` 提供一个能等待已有确认结果的接口。

## 4. 遗留的问题

### O3 stream 入站消息在队列满时被丢弃

- **现象**：`streamToken.Handle` 经 `TryDispatch` 投递，业务队列满时得到 `ErrObjectBusy`，消息被丢弃，只记一条 Warn（`dispatcher/stream_connector.go:71-84`）。
  stream 没有重试，这与根 README §4.4「发送成功即被处理」冲突。
- **相关性：中**。问题不是 worker 重构带来的，worker3 也不依赖它；但修复需要 worker 提供「等待空位的入队」。这是**纯增量**：mailbox 里加一个等待空位的通知
  （worker 取走业务条目或封口时唤醒等待者），`WorkerManagerI` 加一个带 ctx 的入队方法，不改变现有任何不变量。
- **为什么不提前**：真正的语义变化在 stream 层——接收循环在 `Handle` 里等待时不再 `Recv`，靠 gRPC 流控把压力传回客户端；一个慢对象会让客户端的发送变慢而不是丢消息，
  断连的发现也会被推迟。这是产品层面的取舍，需要单独讨论。
- **本轮已做的缓解**：halting 中 `Dispatch` 不再入队（§4.1），RPC 洪峰不会在关闭窗口里把尾部消息挤掉。

### O4 锁丢失 / 续锁失败没有生命周期反馈

- **现象**：`ObjectManager.Refresh` 得到 `pass == false`（锁已不属于自己）时只记日志与指标，对象继续运行（`dispatcher/object_manager.go:361-381`）。
- **相关性：中**。worker3 已经提供了落点：续锁任务里 `mo.RequestClose(原因)`，worker 在该任务返回后立即进入关闭（§7.2）。dispatcher 侧的改动很小。
- **为什么不提前**：要先定策略——丢锁后的 `Destroy` 该不该存盘（此刻可能已有另一个实例）、需不需要新的 `CloseReason` 让业务区分、续锁出错（而非明确丢锁）时怎么办。
- **后续方案要记住的约束**：普通的 `RequestClose` 走的是正常关闭——仍会排空队列、执行 stream 尾部消息。如果丢锁后要求**立即停止执行业务**，
  需要的是一种「强停」语义（接近 Kill 的 kill 标志路径，但原因不同），而不只是多一个 `CloseReason`。

### O5 封口之后与停机期间不再续锁

- **现象**：对象封口后 `IterateShard` 的投递被拒；停机时 dispatcher 的续锁 ticker 随 ctx 一起停止。封口到 Destroy 结束的时间若超过锁的剩余 TTL，锁会过期（§12.8）。
- **相关性：中**。前一半是 worker3 封口语义的直接结果，后一半在 dispatcher。默认配置下余量以小时计（TTL 8h、周期 2h，理想余量约 6h），只有 Destroy 长期卡住或百万级对象排队时才会触及。
- **方向**：与 O4 一起设计。
- **后续方案要记住的约束**：让封口后的 worker 重新接受维护条目会改动排空与等待协议，而且 worker 正在 Destroy 时本来就无法再串行执行续锁。
  要不动 worker 的核心结构，更可行的是由 ObjectManager 在 worker 之外独立维护租约（续锁不必与对象的回调串行，只要与 Release 有先后）。

### O6 批量关闭与客户端重试预算

- **现象**：关闭中的对象对 `Dispatch` 返回 `ErrHalting`；客户端默认重试 8 次、合计约 4.5s，且不读取 `RetryInfo.RetryDelay`（C13、C20）。
  限制 Destroy 并发之后，批量迁移时排在名额队列后面的对象交接时间可能超过这个预算（§18）。
- **相关性：中**。现象由本次重构引入（v1 实际不限并发，代价是把存储与锁服务打满），但修复在客户端或运维配置，不在 worker。
- **方向**：先按 Destroy 耗时规划 `DestroyConcurrency`（§9）；之后可以让客户端按 `RetryDelay` 退避，或让 `ErrHalting` 携带建议的等待时间。

### O8 EOF 之后尾部消息的回复发不出去

- **现象**：接收循环在 EOF 后取消 stream 的 ctx，`Server.Stream` 返回、RPC 结束；之后 worker 处理尾部消息时 `ss.Send` 会失败（`stream/server.go:257-268`）。
  「尾部消息被处理」成立，「尾部消息的回复能送达」不成立。
- **相关性：低**。纯 stream 层：需要把「接收结束」与「连接结束」分开。

### O9 Init 无法取消

- **现象**：`ObjectInitI.InitObject` 没有 ctx，卡住的 Init 既不能取消，也不能被 Kill 接手（中途接手会泄漏分布式锁，§10.4）。
- **相关性：低**。需要改 `core` 的业务接口（breaking），worker3 只是如实报告：卡死探测以 `kind = init` 告警。

### O10 根 README 的两处表述

- §4.4「发送成功（无错误返回）：消息必定被 Object 处理」比实现强：队列满（O3）与 halting 期限之后到达的消息都会被丢弃。应改为 worker3 能兑现的说法（§6.5）。
- §5 仍写「`Unavailable` 一律可重试」，实际需要 `RetryInfo`（C19）。
- **处置**：不是遗留问题，随 worker3 落地、更新根 README 时一并修正（§13）。

### O11 halting 之前入队的 cast 被静默丢弃

- **现象**：cast 入队成功后客户端已经收到 `ErrCast`（视为成功）；若对象在它执行之前进入 halting，任务被 `WrapTaskWithHaltingCheck` 换成 `ErrHalting` 并直接返回（C21）。
- **相关性：低**。本轮已经消除了「halting 中到达的 cast」这一半（入口直接返回 `ErrHalting`）；剩下的一半取决于「halting 之前已入队的请求该不该执行」，是 dispatcher 的语义选择。

### O12 只有服务端推送的 stream 不算活跃

- **现象**：空闲淘汰只看业务条目（RPC、stream 入站消息）。一个对象若只通过 Tick 向已连接的客户端推送、没有入站请求，会被当作空闲淘汰，连接随之断开。v1 行为相同。
- **相关性：低**。是否把「持有 stream 连接」算作活跃是产品语义；worker3 的访问位随时可以接受别的来源。

### O13 Connect 排队期间客户端断开（未验证）

- **现象**（读代码得出，尚未用测试复现）：`Dispatcher.Connect` 用 stream 的 ctx 调 `Process`。客户端在 Connect 任务排队期间断开时，`Process` 提前返回错误、
  `Server.Stream` 结束；但任务仍在队列里，稍后照常执行 `OnConnect` 并 `RegisterStream` 一条已经结束的 stream——业务收到一次没有对应 `Disconnect` 的连接回调。
- **相关性：低**。dispatcher / stream 的问题；处理前先写测试确认。

### O14 `WorkerManagerI` 接口偏宽

- **现象**：框架自己从不调用 `Tick` 与 `Count`（只有标准实现的调度器与基准测试用到，C12）。
- **相关性：低**。worker3 保留这两个方法以维持接口兼容；是否收窄接口等 v1 / worker2 的去留确定后再定。

### O15 按条件批量销毁并报告完成情况

- **来源**：仓库根 `compare.md` §4 W4。需求是按 namespace 清理本机对象，并知道哪些已经退出，而不是只得到「Kick 已发送」。
- **相关性：低**（可选能力，不是本次重构必须新增的 API）。
- **方向**：一次遍历固定具体实例的名单（按实例身份，不按 key：同 key 之后重建的实例不在名单里），给它们置 `close` 标志，返回匹配数；
  完成情况由调用方按名单查询「该实例是否已到 done」。worker3 的关闭标志与 `Destroy` 名额可以直接复用，不需要第二套限流。
- **后续方案要记住的约束**：它只清理本节点当次选中的实例，不封禁 namespace、不阻止新建，也不是全集群清理；「已退出」只表示退出流程走完，不保证业务存盘成功。
- **2026-11-11 的进展**：`CheckAndKickObjects` 的判断函数与 `IterateShard` 的回调已经带完整的 `ObjectKey`（design.md §19 Q31），「按 namespace 选中并登记关闭」现在用现有入口就能做到
  （关闭原因固定是 `Migrating`）。还缺的是：可指定的关闭原因、按实例身份固定名单、以及完成情况的查询。
