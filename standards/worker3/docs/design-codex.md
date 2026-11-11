# worker3 总体设计（独立设计稿）

日期：2026-11-05。状态：设计提案，未实现。

本文选择 **一个 manager 事件循环拥有调度状态，每个 worker goroutine 串行执行对象操作**。准入、队列、关闭意图、负缓存、bypass 计数和 Destroy 配额都由 manager 单写；不在 worker3 内叠加并发 map、mailbox 锁、生命周期原子和销毁权 CAS。Tick 是普通 FIFO 中的一种任务。关闭意图是持久状态，不是可能投递失败的一条消息。

这项选择有明确代价：所有任务经过 manager，吞吐必须实测；任务和 provider 接口需要一次明确的版本升级。本文优先保证模型简单、契约完整，不以保持旧签名为前提引入多组可选挂钩。

## 0. 范围、证据和文档归属

- 本次只新增本文，不修改实现、测试或已有文档。未读取 `standards/worker3/docs/` 内其他设计者的文件，也未使用子 agent。
- 证据来自本次工作树，而非只看 Git HEAD。基线 HEAD 为 `c088e116526fbe1a736462138ab140aa4b755f4b`；开始时已有 README 修改、worker2、fifo 和分析记录等未提交内容，均按现状核对。
- 下文 `file:line` 均为相对仓库根目录的路径及本次读取的行号。旧分析记录仅提供核查线索，不作为实现正确性的证据。
- 已阅读根 README、CLAUDE，及 worker、worker2、provider、core、dispatcher、server middleware、stream、internal、syncx、concurrenthashmap、hashring 的相关实现和模块设计。另追踪 client retry、panicwrap、last 及锁接口，核对 gRPC/protobuf 本地依赖源码。
- `CLAUDE.md:14-25` 规定系统设计归 README、用法归代码注释，且 README 不放接口定义和测试计划。本任务明确要求独立设计稿、辅助函数签名及测试设计，因此本文按任务要求包含这些内容；落地时再把稳定设计归入 README，把调用约束写到 Go 注释。本文不是要把实现细节全部搬进 README。

## 1. 现状与需求验证

### 1.1 旧 worker 已提供的能力

| 能力 | 已实现的部分与边界 | 代码证据 |
|---|---|---|
| 按对象隔离 | 每个 key 一个 worker goroutine；不同 key 可并行 | `standards/worker/manager.go:577-586` |
| 同 key 创建合并 | 查找、创建、插入、首个任务入队在同一桶写锁内；常规并发请求不会各建一个 worker | `standards/worker/manager.go:253-264`；`algo/container/concurrenthashmap/bucket.go:97-110` |
| 普通路径串行 | Init 后进入循环，task、Tick、BeginDestroy 和正常 Destroy 在该 goroutine 上执行；不含 bypass、Kill | `standards/worker/worker.go:57-67,132-169,174-190` |
| 有界任务队列 | QueueSize 默认 1024；满时立即返回可重试的 ErrObjectBusy | `standards/worker/manager.go:21-24,259-263,581`；`standards/worker/worker.go:259-265` |
| 延迟创建与仅已有对象投递 | Dispatch 按需创建；TryDispatch 不创建；适合 stream 生命周期入口 | `standards/worker/manager.go:246-285`；`dispatcher/stream_connector.go:71-100` |
| 两段式停止 | BeginDestroy 发 HALTING、等待 RecvDone 或超时，worker 期间继续处理 task；正常 cleanup 最后 Destroy | `dispatcher/managed_object.go:121-143,166-181`；`standards/worker/worker.go:110-127,157-166,187-190` |
| 生命周期与分布式唯一性解耦 | factory 创建 ManagedObject；Init 经 Occupy 路由校验、抢锁、业务 Init；Destroy 关闭流、业务清理、释放锁 | `core/worker.go:41-75`；`dispatcher/managed_object.go:63-94`；`dispatcher/object_manager.go:270-335` |
| 绕过队列 | TryExecute 在调用方 goroutine 执行；Init 成功后才开放，正常 cleanup 等已有 bypass 完成 | `standards/worker/manager.go:288-308`；`standards/worker/worker.go:93-95,193-202` |
| 周期与淘汰 | 分片 Tick、按数量/空闲时间的 LRU 淘汰；关闭走 Kick；配置为 0 时关闭相关能力 | `standards/worker/manager.go:137-157,163-224,596-603`；`internal/evictor/evictor.go:102-137` |
| 异常隔离和观测 | task/Tick panic 被捕获；提供创建、销毁、投递失败指标。不是所有错误都有日志，也不是所有生命周期异常都被正确收尾 | `standards/worker/worker.go:76-82,151-154,208-227`；`standards/worker/metrics.go:33-115` |

### 1.2 逐条验证用户提出的需求和问题

| 用户描述 | 结论 | 核对结果及证据 |
|---|---|---|
| 除 bypass 外，create/destroy/rpc/stream/tick/kick/kill/refresh 应串行；Tick 改进标准队列 | **正常路径部分满足；Tick 改道是新要求；Kill 是必要的特殊接管路径** | 旧 `ctlTick` 与 `ctlKick` 共用 ctlCh，容量 16，Tick 满则丢：`worker.go:17-30,151-169,268-281`、`manager.go:582`。实际 Refresh 经 `ObjectManager.dispatchRefresh → IterateShard → taskCh`，`ctlRefresh` 本身是空分支：`dispatcher/object_manager.go:194-207`、`worker.go:155-156`。不能把旧 refresh 误认为已经是可靠控制消息。永久卡死的 worker 不可能再亲自执行 Kill；新设计把“控制决策串行”和“紧急执行权转移”分开表述。 |
| 已有分段停止，为无重试的 stream 预留排空时间；RPC 可重试 | **动机和已有功能准确，但旧实现保证不完整** | 客户端 HALTING 后 CloseSend：`stream/client.go:118-125`；服务端 RecvDone 在接收/Handle 循环退出时关闭：`stream/server.go:250-265`。RPC 默认只重试 `Unavailable + RetryInfo`，并非所有错误都可重试：`core/error.go:79-97`、`middleware/client/retry.go:39-44,65-94`。stream 的重连不是消息 ACK/重放；Handle 队列满只记日志：`dispatcher/stream_connector.go:75-83`。 |
| worker 目前只能 manager kick 主动停止，希望 RPC/Tick 返回特殊错误后主动退出 | **基本准确，主动退出协议不存在** | 除 Init 失败、Kill 等异常路径外，正常关闭来自 ctlKick；Task 不返回值，ObjectI/ManagedObjectI.Tick 也不返回 error：`core/worker.go:39,67`、`core/object.go:103`。middleware 将 handler error 直接放入结果或在 Cast 中忽略，没有通知 worker：`middleware/server/delegate.go:192-197,216-225`。不能只让 worker 检查一个它根本收不到的 error。 |
| Init 外部错误可能引起频繁重建，需要带 TTL 的错误标记与负缓存 | **准确** | Init error 后 drain，再 cleanup 摘除；下一次 Dispatch 立即新建：`worker.go:84-90,187-190`、`manager.go:256-264,590-593`。两次 drain 中间到来的请求还可能被改回 ErrObjectMoved，放大重试。当前 core 只有 retry marker，没有 init backoff marker：`core/error.go:11-21,79-97`。 |
| batch destroy 未限制真实并发，长尾又拖住整批 | **并发问题准确；“长尾 Destroy 拖批”需要限定** | ack 在 `handleControl` 返回后关闭，此时只是开始 halting：`worker.go:139-142,160-166`。batchClose 等这些 ack，不等 Destroy：`manager.go:398-424`；并且在遍历完整个 bucket 后才检查 batch，单桶可超额。旧实现的慢 Destroy 主要拖住末尾 verify；拖住逐批 ack 的可能是慢 task、同步 BeginDestroy 或已 halting 不再读 ctlCh。若只把 ack 移到 Destroy 结束，才会把长尾 Destroy 直接变成逐批屏障；两种设计都不采用。 |
| Kill 有严重 data race，允许假设被杀业务永不醒来 | **风险真实；CAS 只解决部分问题，冻结假设还需明确边界** | Kill 在调用方摘除并 Destroy：`manager.go:321-334`；managed 发布/读取无 Kill 专用同步：`worker.go:93,208-217`。它不验证 Init/Destroy/连接管理阶段，不等 bypass，可能与 streams 修改并发：`dispatcher/managed_object.go:82-85,106-117`。冻结业务不能解决已有 bypass，也不构成 Go happens-before。新设计见 §9，特别区分框架状态与业务内存的安全性。 |
| Destroy error/panic 只输出日志、不影响系统，是有意设计，需要改注释 | **策略采纳；“现在都会输出日志”不准确** | 用户 Destroy 的普通 error 被 `_ = panicwrap.DoE(...)` 丢掉；DoE 只记录 panic，不记录普通 error：`dispatcher/managed_object.go:89-94`、`algo/utils/panicwrap/panicwrap.go:90-99`。自定义 ManagedObject.Destroy error 被丢弃，panic 只取栈未输出：`worker.go:208-218`。`core/object.go:28,93` 却说框架可能重试，须更正为框架不因 error/panic 重试。 |
| bypass / halting 有 race，ScopedWaitGroup 似乎有 bug | **前半准确；当前 ScopedWaitGroup 未发现所述 bug** | bypass 调用 `WrapTaskWithHaltingCheck → IsHalting`：`middleware/server/delegate.go:151-158`；普通 bool 在 BeginDestroy 写、bypass 读：`dispatcher/managed_object.go:123,148-159`。而当前 syncx 的 state/pending/drained 全在同一个 mutex 内，End 可封闭初始态：`algo/utils/syncx/waitgroup.go:128-135,160-195,208-235`。正常初始化发布、正常 Destroy 等待已有保护，不能把该使用层 race 归罪于 wait group。 |
| manager 应串行处理 tick/destroy/refresh/evict/hashring update 等 | **是新设计目标，旧实现不满足统一串行** | 旧 manager 有 Tick 和 eviction 独立 goroutine，Kick/Kill/Stop 在调用方执行：`manager.go:163-224,312-379`。ObjectManager 另有环/续锁/Stop 循环：`dispatcher/object_manager.go:148-174`，它反而会被同步 CheckAndKickObjects 的等待阻塞。 |
| 利用串行假设减少锁和原子，优雅简单 | **方向合理，不是“所有同步都能消失”** | 旧并发 map 组合操作本身正确，但回调处在桶锁内，不能做业务或等待：`algo/container/concurrenthashmap/hashmap.go:46-52`、`bucket.go:85-110,158-166`。worker3 用单写归属替代这些共享调度状态；gRPC Send、业务 bypass、外部锁库自己的同步仍须保留。 |
| worker2 可取长处，如变长队列，避免过度复杂 | **采纳局部能力，不照搬状态和挂钩体系** | `internal/fifo/fifo.go:43-44,61-94,108-117` 有上限、按需扩容、Pop 清引用、排空释放大数组，可直接复用。worker2 已有 gate 和正常 Destroy permit；但共享状态含 mailbox mutex、多项 atomic、claim/killDestroy/pub：`standards/worker2/worker.go:65-104,737-790`。其 Tick 是独立槽、优先于普通任务，仍不符合本次 FIFO 要求：`mailbox.go:50-57`、`worker.go:557-579`；Kill 仍先删 map，再在 caller 上销毁且未经过普通 destroySem：`manager.go:255-263`、`worker.go:966-991`。 |

上表未带目录的 `worker.go`、`manager.go` 指 `standards/worker/`；worker2 的行均明确带路径。

### 1.3 必须一起解决的调用链缺口

1. **没有统一封口点。** halting 时 task 优先，只要持续有入队，可能永远不检查 haltingDone；`drainTasks` 也可能永不结束。证据：`standards/worker/worker.go:113-127,247-265`。关闭超时不能只放在一个持续忙碌时不执行的 select 分支。
2. **逃逸的投递闭包能向死 worker 成功入队。** `IterateShard` 捕获 `*Worker`，生命周期结束后没有准入检查：`standards/worker/manager.go:564-572`。map 桶锁只能保护当次遍历，无法保护闭包未来的使用。
3. **Stop 存在检查与创建间隙。** Dispatch 在 map 临界区外检查 closed；一个已通过检查的调用可以等 Stop 扫过桶后再创建：`standards/worker/manager.go:248-258,362-379`。stateless 无 FakeRing 兜底。另 `WaitStop` 只等调度 goroutine，未等对象：`manager.go:168,192,540-543,584`。
4. **旧连接未绑定代次。** streamToken 保存旧 `oh`，却按 key 把任务投给当前 worker：`dispatcher/stream_connector.go:22-26,75-79,94-99`。即使 TryDispatch 不创建，也可能在同 key 重建后运行旧 handler。续锁/遍历闭包同样需要身份绑定。
5. **BeginDestroy 的 deadline 不是同步 Send 的 deadline。** 它先串行调用 `ss.Halting()`，之后才启动等待：`dispatcher/managed_object.go:130-141`；Halting 持发送锁调用 gRPC Send：`stream/server.go:141-147`。网络流控可把 worker 卡在“开始关闭”中。
6. **RecvDone 不等于业务处理完成。** 接收循环只是把消息入队，且随 EOF 取消 stream context：`stream/server.go:257-268`。不能用这一信号直接结束 transport 或直接 Destroy；还须处理队尾任务及回复。
7. **Init 失败、nil 和 panic 的责任需明确。** `ObjectManager.initObject` 已将业务 Init panic 转成 error，stateful 失败走 Release 回滚：`dispatcher/object_manager.go:324-332,350-358`。但 nil ObjectInit 返回 `(nil,nil)`：`object_manager.go:251-254`；worker 对成功 Init 未检查 Object 非 nil：`worker.go:84-95`。自定义 factory/ManagedObject 的 panic 又是另一条边界，不能混为一谈。
8. **Destroy 清理步骤互相遮蔽。** `ss.Close` 未逐项保护，panic 会跳过业务 Destroy 和锁释放：`dispatcher/managed_object.go:80-94`。只在 worker 最外层 recover 不足以保证后续清理尝试。
9. **续锁目前可丢且失败无生命周期反馈。** 普通队列满时 dispatch error 被忽略；Refresh 的 pass=false 仅日志和指标：`dispatcher/object_manager.go:194-207,364-379`。迁移同步等待期间甚至不再派发续锁。

两处文档不能作为代码事实：根 `README.md:281-283` 仍写所有 Unavailable 都可重试，与 `core/error.go:89-95` 不符；`standards/worker/README.md:84-85` 写 End-before-Begin 是 no-op，与当前 `algo/utils/syncx/waitgroup.go:190-195` 不符。当前 worker 的 timeout 字段注释已经是 3s（`manager.go:57-64`），不能再引用旧记录报告它仍写 5s。

### 1.4 本次验证与外部依赖核对

临时副本：`/tmp/hive-worker3-codex.jHSPBN`，复制时排除了整个 `standards/worker3`、`.git` 等目录。探针仅写在副本 `standards/worker/codex_design_probe_test.go`；Go build cache 也放在该临时目录。没有在原仓库运行会生成文件的探针。

| 本次执行 | 观察结果 |
|---|---|
| `go test ./standards/worker -run 'TestCodexProbe(DestroyBatch\|Escaped\|InitFailures)' -v -count=1` | 三项探针通过其“复现旧缺陷”的断言：DestroyBatch=2 时 6 个 Destroy 均在任何一个返回前进入；Stop 后保存的 dispatch 返回 nil，死 worker 队列内留下 1 个任务；4 次失败后再请求触发 4 次 Init。日志 `probes.log`。 |
| `go test ./standards/worker -run TestCodexProbeKillRebuildsBeforeDestroyReturns -v -count=1` | 在旧业务永久阻塞、旧 Destroy 仍被门闩挡住时，新同 key worker 已完成 Init 并执行任务。原阻塞回调不唤醒，符合本次 Kill 前提。日志 `kill-rebuild.log`。 |
| `go test -race ./standards/worker -run TestCodexProbeBypassHaltingRace -v -count=1` | **预期失败**，race detector 指向 `managed_object.go:123` 写与 `managed_object.go:149` 读；调用链包含 TryExecute/ScopedWaitGroup.Do。日志 `bypass-race.log`。 |
| `go test -race ./algo/utils/syncx -count=3` | 通过（2.598s）。结合锁内状态推导，当前版本没有复现所怀疑的计数/End-before-Begin 缺陷。不是对所有可能使用方式的证明。日志 `syncx-race.log`。 |

探针不属于交付代码，临时文件可能被清理。复现关键是门闩，而非 sleep：阻止 Destroy 返回后统计已进入数；等 Stop 返回后调用逃逸闭包；每轮等旧 key 离开后再触发 Init；在 bypass 内持续读 IsHalting，同时 Kick。

通过 `go env GOMODCACHE` 定位 `/Users/dongcheng/Project/go/pkg/mod`，核对了本项目锁定的依赖：

- `google.golang.org/grpc@v1.79.3/status/status.go:96-126`：包装 error 后 code/details 保留，message 可变；不应按错误字符串识别协议。
- 同版本 `internal/status/status.go:116-145`：Proto 返回克隆，OK 不能附 details，WithDetails 追加 detail。因此“成功但请求退出”也需要一个内部非 OK 信封，不能直接给 OK 加 detail。
- 同版本 `stream.go:122-138`：SendMsg 可能受流控阻塞；成功返回不是对端处理 ACK；SendMsg/CloseSend 的并发限制必须保留。
- `google.golang.org/genproto/googleapis/rpc@v0.0.0-20260209200024-4cfbd4190f57/errdetails/error_details.pb.go:63-90,146-165`：ErrorInfo 支持 domain/reason/metadata；RetryInfo 是客户端重试建议，不能拿它单独充当服务端生命周期指令。

## 2. 目标与非目标

### 2.1 目标

1. 每个对象正常路径只有一个执行者，Init、业务、连接管理、Tick、Refresh、BeginDestroy、Destroy 不重叠；不同对象仍可并行。
2. 同一个对象代次，任务准入、封口、执行分配与完成有清楚的线性化点。已接纳任务不因关闭、队列替换、panic 或旧句柄而消失。
3. Kick/Stop/迁移/主动退出形成不可撤销的关闭意图；不能靠下一次重试补丢失。
4. 保留两段式 stream 停止，封口后只排有限的已接纳集合；Destroy 真正结束后才允许同 key 重建。
5. 全 manager 的 Destroy 硬并发上限，任何一个完成即可补位。
6. 特殊错误可表达本对象主动退出和本 key 的 Init 退避；不让这些内部指令误触发客户端重试。
7. 框架调度字段无 data race；bypass 的业务并发、Kill 的业务内存限制显式写入契约。

### 2.2 非目标及保证边界

- 不实现持久化任务队列、分布式 exactly-once、stream 消息 ACK/重放。保证的是**进程存活且符合回调契约时，本 manager 接纳的本地任务**。
- 不承诺任意阻塞回调能在固定时间停止。Go 不能安全强杀 goroutine；Init/Destroy 不适用本稿 Kill 假设。
- 不把 RPC 的“结果超时”解释为“业务没执行”。在途调用可能已有副作用，不能自动标成可安全重试。
- 不修复所有分布式锁问题，不新增存储层 fencing。锁超时、迟到的后端 Release、注册租约失效、业务超过锁 TTL 都有独立约束（§16）。
- 不保证与旧 WorkerManagerI 二进制/源码兼容，不做大量可选接口的隐式降级。
- 不追求全局任务 FIFO。只保证同对象普通任务的接纳顺序；少量生命周期/续锁控制可在任务边界先执行。

## 3. 总体架构：状态只放在一个地方

### 3.1 goroutine 与状态归属

```text
RPC / Stream / Admin callers
          | commands + admission replies
          v
+----------------------------------------------------+
| Manager event loop                                 |
| registry, generations, FIFO queues, close intents   |
| bypass reservations, negative cache, LRU, timers    |
| destroy ready queue, permits, receipts              |
+----------------------------------------------------+
          | one operation at a time      ^ completion events
          v                             |
  +----------------+              +----------------+
  | Worker A       |              | Worker B       |
  | user object A  |              | user object B  |
  | serial runner |              | serial runner |
  +----------------+              +----------------+

Bypass caller -- reserve / release --> Manager
       | runs against an immutable object view

Ring bridge -- immutable snapshots --> Manager
Drain waiter -- generation-tagged event --> Manager
Kill cleanup runner -- completion --> Manager
```

| 执行主体 | 独占的状态 | 可以做的事 |
|---|---|---|
| 1 个 manager loop | 普通 Go map、每 key 的 generation/phase、FIFO、inFlight、closeIntent、bypassCount、缓存及预算、Destroy 计数/等待队列、定时器和等待收据 | 校验、入队、出队、分配执行、发布结果、推进状态；不运行用户 callback、不等网络、不等对象退出 |
| 每个已创建 worker 1 个 runner | ManagedObject、用户对象、当前操作的局部变量；dispatcher 的 streams 等可变框架对象字段 | 只执行 manager 下发的一个操作，返回事件，然后等下一条；自己不增删 registry、不改 manager 状态 |
| bypass 调用方 | 该次调用局部变量、manager 发出的 reservation | 在调用方执行；通过可靠完成事件释放 reservation，不直接读写 phase/halting |
| ObjectManager 的环桥接循环 | 接收 hashring 快照的顺序 | 发布只读路由快照、把固定快照交给 manager；不做迁移等待和续锁调度 |
| 临时 drain waiter | 当前 generation 的 done/deadline channel | 等 stream 接收结束或期限，发送一个事件；不访问 managed 的可变字段 |
| 必要时 1 个 Kill cleanup runner/对象 | 已授权的清理操作局部变量 | 原 worker 永久卡住时替代它收尾；同样必须得到 Destroy 名额 |

stream 内部的接收与 HALTING 发送辅助 goroutine 见 §10，不属于对象业务执行者。普通 worker 不再需要额外 ticker/evict goroutine；manager 自己维护一个可 reset timer 和到期任务集合。临时等待者可用 context 退出，计入关闭收尾。

**worker3 调度状态不需要显式 mutex/atomic。** 通过 channel 交接对象初始化结果和操作结果建立内存顺序。仍保留 ObjectManager 用于对外查询/Occupy 的只读环快照发布（一个 atomic），gRPC Send 的串行保护，以及外部依赖自己的同步。单写模型不是取消 I/O 库的锁。

### 3.2 registry 与身份

registry 用 `(namespace, objectKey)` 结构体为 key，不以未转义的冒号拼接字符串作为唯一性判断。RouteKey 是同代次的不可变属性，冲突投递返回 InvalidArgument。日志仍可用 WorkerKey 的显示形式。

每次新建使用 manager 单调递增 generation；对外句柄 `WorkerRef` 是不透明的 `(manager instance, key, generation)`。任务、streamToken、续锁、DestroyDone、关闭收据均绑定它。跨 manager 或陈旧 generation 返回 ErrObjectMoved，不能退化成按 key 再查一次。generation 溢出视为不可继续创建的内部错误，不回绕复用。

条目在 Init 前登记，直到正常 Destroy 完成或无对象的失败收尾完成才删除。Init 负缓存另存轻量记录，不占 worker goroutine；Exist/Count 不把它冒充活对象。

### 3.3 通信与背压

- 普通请求入口是有界 `submitCh`，请求带容量 1 的准入回复 channel。入口满立即 ErrObjectBusy，此时还未接纳任务。
- Kick、Kill、Stop、路由变更走独立的有界管理入口；发送采用可靠等待，满时不能 `default` 丢弃。入口不等待业务，最多等待 manager 处理 CPU 状态转换。公开方法返回意味着意图已登记，具体等待层次见 §11。
- worker completion、bypass release 等走可靠 `completionCh`，可以对生产者施加背压；manager 永远不等待这些生产者，也不在事件处理过程中等待另一个事件，因此不存在互等环。
- 不关闭上述多生产者 channel。manager 结束时关闭只读 `done`；shutdown 最后一阶段须解决已经处理的准入请求。入口在 done 后优先检查已经存在的 reply，只有确实没有 reply 才返回 ErrClosing，不能无限等无人处理的命令，也不能否认曾经成功的接纳（详见 §11.4）。
- 一旦准入命令已送入，提交函数必须拿到 manager 的准入答复，不能因 ctx 取消就自行声称“未接纳”。ctx 可以使 manager 拒绝尚未接纳的请求；如果已经接纳，就返回对应 Future，再由等待结果的 ctx 决定是否继续等。
- 每个 worker 只有容量 1 的执行 command channel。manager 发出前记录唯一 inFlight；前一 completion 未处理前不发下一条。这个 channel 不承载排队深度，也不接收外部直接投递。分配是不可撤销的执行承诺，关闭只取消仍在 FIFO 中的请求；已经分配但尚未获得 CPU 的操作，也按在途处理，不能一边取消它、一边让其后来开始。

Init 失败且回滚已完成、以及 Destroy 完成都是 runner 的终结分支：发送 terminal completion 后退出，不再等待新 command。manager 只在 terminal 事件后结束对应条目。辅助 waiter 也有唯一结束事件/计数，不能因业务 map 已空就遗留 goroutine；Kill 的冻结 runner 单列为 orphan。

manager 每轮分别给 completion、管理事件、业务准入、扫描和派发有限工作预算，所有非空类别都会获得处理机会。到期事件在每轮开始及派发前检查。不能只依赖 Go select 的概率公平；也不能无限 `drain completions` 或一次扫完百万对象再处理 Stop。

### 3.4 普通队列与控制状态

每条目一条 `internal/fifo.Queue`，只由 manager 访问，最大长度 QueueSize；初始不分配，增长/缩容沿用现有实现。已经分配给 runner 的操作单独记 inFlight，不重复算在队列长度内。队列元素包括 RPC、Cast、普通用户任务、StreamData/Connect/Disconnect 和 Tick。

控制面只保留有限状态：一个 closeIntent、一个 refreshPending、必要的生命周期下一步。重复 Kick 合并；重复 Refresh 合并为“还需要一次续锁”；不存在 16 个可以被 Tick 填满的匿名控制槽。

Tick 入队后与普通任务严格按 FIFO 相对顺序执行，不能在执行时再被搬到队头。每对象最多一个已接纳且尚未完成的 Tick；重复机会合并/跳过，不修改已入队 Tick 的 round/时间。满队列时未接纳的 tick opportunity 可以丢弃并计数；**已接纳 Tick 在关闭时也必须有明确 canceled 结果/指标**。

## 4. 任务契约与接口方向

### 4.1 为什么要改变旧 Task

旧 `func(obj, err)` 同时承担执行业务和通知失败，worker 看不到业务返回值。它还允许任意失败回调阻塞收尾；外层 recover 也无法知道 callback 是否已向 RPC waiter 发过结果。仅添加一个返回 error 虽能识别主动退出，仍不能让 manager 在 Kill 时独立完成等待者。

worker3 选择分离 **业务执行函数** 和 **框架拥有的完成记录**。概念接口如下；这是拟议契约，不是实现代码：

```go
type Task struct {
    Context context.Context
    Kind    TaskKind
    Run     func(WrapObject) (any, error)
}

type TaskResult struct {
    Ref     WorkerRef
    Value   any
    Err     error
    Started bool
}

// Implementations expose only this read interface.
type Future interface {
    Done() <-chan struct{}
    Await(context.Context) (TaskResult, error)
}

Dispatch(key ObjectKey, task Task) (Future, error)
TryDispatch(key ObjectKey, task Task) (Future, error)
DispatchTo(ref WorkerRef, task Task) (Future, error)
TryExecute(key ObjectKey, task Task) (TaskResult, error)
```

Task 的 Kind 由可信框架适配器产生；普通用户默认 User，不能伪装成生命周期/Refresh 操作。Refresh、Init、Destroy 不对外开放成任意函数控制消息。每次提交分配独立 envelope/Future；复用 Task 值提交两次代表两次请求。

Task.Context 为准入和未分配任务的取消依据，nil 按 Background；不为每个排队任务创建等待 goroutine，只在准入/出队时检查。RPC 使用原请求 ctx，Cast 使用 detached ctx。StreamData 的排队生命期不绑定会在 EOF 后终止的 connection ctx；message ctx 仍传给用户 handler，transport ctx 只控制尚未接纳消息的背压等待。已分配 Run 的取消由业务协作处理，manager 不因 ctx 到期提前释放对象或给它补发一份任务。

Future 的具体实现和完成权限留在 manager 实现包，core 只暴露只读接口。结果先写入，再关闭 done，读者在 done 后读取不可变结果。只有 manager 能 resolve，所以不需要每任务 sync.Once/CAS。`Await` 的第二个 error 是“本次等待被取消”；它不 resolve Future、不重复提交、不撤回已经运行的业务。Run 的返回值完成后不得继续被业务修改，避免 RPC 编码时共享对象状态。

TaskResult.Ref 由 manager 填充，不由 Run 构造；Connect 的调用方从成功结果取得本次 generation，避免在返回后再按 key 查询而拿到另一个对象的身份。

### 4.2 接纳与完成的线性化点

```text
Submit command
      |
      v
Manager admission decision
      | reject                    | accept
      v                           v
error, no Future             enqueue + Future
Run count = 0                    |
                                 +--> cancel before assignment --> Result(error, Started=false)
                                 |
                                 +--> assign once --> Run once --> Result(value/error, Started=true)
                                                     |
                                                     +--> Kill --> Result(aborted, Started=true)
```

- 返回准入 error：没有接纳，Run 永不调用，没有留在队列中的“幽灵任务”。
- 返回 Future、error=nil：manager 对该 envelope 负责。只能从 queued 转成 assigned 或 completed；从 assigned 转成 completed；没有 completed→queued。
- task 运行时的 panic 在 runner 边界转 ErrServerPanic，发送 completion。Init、BeginDestroy、Refresh、Destroy 各有独立的异常结果，不用一个外层 recover 模糊吞掉。
- runner 顶层另有“异常退出而未发送 completion”的兜底通知，例如 Run 调用 runtime.Goexit 时 defer 仍能报告退出。manager 用 operation ID 完成未结任务、拒绝后续队列，并在确认旧执行者已经停止后安排有配额的清理；不恢复业务执行。进程 fatal error/os.Exit 不在本地完成保证内。
- manager 收到 ExecDone 后，先消费生命周期错误指令，再 resolve Future，最后才允许分配下一操作。主动退出不会“先回结果、后碰运气投 Kick”。
- 关闭时取消排队 RPC，只发布失败结果，不调用其 Run；取消已接纳 Tick 有内部 completion 计数。这样错误完成无需在 manager 内执行用户回调。
- Kill 可以让永久阻塞的那次 Future 结束，但不声称业务回滚；结果 Started=true、ErrExecutionAborted，无 RetryInfo。被杀 callback 不再拥有结果通道，不能重复完成。

“恰好执行或以错误完成一次”具体为：每个已接纳任务有且只有一个终态；Run 最多调用一次；没调用 Run 的任务一定有非 nil 的失败结果；调用过 Run 的任务结果可能仍是错误。没有 Kill 且业务永不返回时，Future 可以一直 pending，这是活性限制，不伪装成已完成。

### 4.3 各入口的拒绝优先级

先检查目标身份和参数，再检查 manager/worker 阶段、任务 ctx，最后检查容量。已取消/到期且尚未接纳时返回对应 Canceled/DeadlineExceeded，不产生 Future；已接纳但未分配时完成 Future，不运行 Run。优先级固定，不由多个 channel select 的随机选择决定。

| 入口/条件 | 返回与副作用 |
|---|---|
| Dispatch，manager 接受新业务、key 不存在 | 校验路由和 Init 预算，登记唯一 Initializing 条目、接纳任务、启动 Init；返回 Future |
| Dispatch，Init 负缓存有效 | 返回去掉内部 marker 的缓存错误，不建 worker、不创建 Future、不访问锁/DB |
| TryDispatch，key 不存在或只有负缓存 | ErrObjectNotExist；不触发 Init |
| DispatchTo，ref 不属于当前代次 | ErrObjectMoved；不会投给新代次 |
| 正在 Initializing | 普通请求可排队，满则 ErrObjectBusy；bypass 返回 ErrObjectNotExist，可回落到普通 Dispatch |
| Running，队列有空位 | 接纳；否则 ErrObjectBusy |
| manager Stopping | 新 RPC/Cast/User/Connect、Bypass 返回 ErrClosing；已有连接的正确 ref 可在该 worker 封口前继续 StreamData/Disconnect |
| Quiescing/Halting | 新 RPC/Cast/User/Connect、Bypass 返回 ErrHalting；已有 stream 按 §5 继续；Tick 不再接纳 |
| Sealed/WaitingDestroy/Destroying | 所有新业务拒绝；当前 ref 返回 ErrHalting，陈旧/消失 ref 返回 ErrObjectMoved；Disconnect 可将这两者当作已拆除终态 |
| TryExecute Running | manager 预留 bypass reservation 后在 caller 执行并等待 release 被记录；外层 error=nil，业务错误放 TaskResult.Err |
| TryExecute 的业务错误 | 不得重新 Dispatch；只有“未执行且 ErrObjectNotExist”允许 fallback。ErrHalting/ErrClosing/ErrObjectBusy 直接返回 |

`TryDispatch` 是“当前 key 已存在才投递”，**不是**“投给原先的那一个对象”；stream 必须使用 DispatchTo。表内 stream 例外只能由连接持有的 ref 使用，不能通过普通入口绕过停机封口。

## 5. 生命周期与状态机

```text
Absent -- admitted request --> Initializing
                               | success
                               v
                            Running
                               | close intent
                               v
                           Quiescing
                     no new RPC / bypass
                     wait active bypass
                               |
                               v
                            Halting
                  BeginDestroy + stream drain
                               |
                       EOF barrier or deadline
                               v
                             Sealed
                    drain finite accepted work
                               |
                               v
                         WaitingDestroy
                      refresh remains eligible
                               | permit
                               v
                           Destroying
                               | completion
                               v
                              Gone

Initializing -- failed + rollback --> NegativeCache or Gone
Initializing -- success + close intent --> Quiescing
Running/Halting -- valid emergency Kill --> Sealed --> WaitingDestroy
```

NegativeCache 是 manager 的无对象记录，不是占着 goroutine 的 worker phase。Closing 作为统称，包含 Quiescing 到 Destroying。Init 中收到 closeIntent 保存在条目上；成功后不能短暂开放 Running/bypass。

| 阶段 | 新业务 | 已接纳队列 | Tick | 控制/续锁 | bypass |
|---|---|---|---|---|---|
| Initializing | RPC/Cast/User/Connect 排队；无合法已连接 stream | 等 Init；失败全以同一 Init 结果完成 | 不接纳 | closeIntent 立即保存；Kill 拒绝；还不能 Refresh 未拿到的对象 | 拒绝 |
| Running | 正常准入 | FIFO 运行 | 同一 FIFO | 任务边界处理 close/Refresh | 允许并发执行 |
| Quiescing | 拒绝新 RPC/Cast/User/Connect；旧 stream 可继续 | FIFO 内尚未分配的 RPC/Connect 用 ErrHalting 完成；已接纳 Cast/User/Stream 保留 FIFO 执行 | 队内 Tick 取消 | 关 bypass 门；等 count=0 前仍可处理保留任务和 Refresh | 拒绝新的，等已有的 |
| Halting | 仅旧 stream 的 Data/Disconnect 可入队 | 处理 stream 等保留任务 | 不运行 | BeginDestroy 恰好一次；等待事件/期限；仍 Refresh | 拒绝 |
| Sealed | 全部拒绝 | 仅排空封口前有限集合；Kill/丢锁则以错误完成剩余业务 | 取消结果已记录 | Refresh 可继续；不再启动新 BeginDestroy | 必须已归零才进入正常 Destroy 等待 |
| WaitingDestroy | 全部拒绝 | 普通队列为空 | 无 | 持有 registry 占位；可 Refresh；不占 Destroy 名额 | 无 |
| Destroying | 全部拒绝 | 空；在途操作只有 Destroy | 无 | 不启动任何 Refresh/再次 Destroy；重复关闭加入同一收据 | 无 |
| Gone/缓存 | 不存在/按缓存拒绝 | 无未完成任务 | 无 | 陈旧事件忽略并计数；缓存不续锁 | 无 |

严格区分两次封口：Quiescing 关闭“新业务/bypass”，Sealed 关闭“已有 stream 的后续投递”。管理意图一直可合并；完成事件一直可以到达，并不是简单关闭所有 channel。

BeginDestroy panic 或返回 nil channel 视为生命周期契约错误：记录错误，直接 Seal，排空已经接纳的保留任务，再进行正常 Destroy 清理尝试；不能等待 nil channel，也不能把它统计成正常 EOF。若 BeginDestroy 本身永久阻塞，deadline 仍能让 manager Seal 准入，但不能并发运行后续 Destroy；这属于不满足快速返回契约的实现，必须在诊断中显示其在途阶段。Refresh panic 作为续锁错误报告并有限退避，不能无声丢掉 completion。

Quiescing 等 bypass 时，manager 和 worker 都不做阻塞式 Wait。已有 bypass 若同步请求同对象，新请求立即 ErrHalting；此前已接纳的 RPC 得到失败结果，已有 User/Cast/Stream 仍能前进。因此不会建立“worker 等 bypass、bypass 等无人消费的同对象队列”的等待环。普通业务 callback 同步等待本对象的新业务仍被禁止，这是串行 worker 固有的重入死锁。

## 6. 关闭、Destroy 配额与 map 摘除

### 6.1 一条共同关闭路径

Kick、迁移、空闲淘汰、Stop、业务退出都调用 manager 内同一个 `requestClose(entry, reason)` 状态转换：

1. 写入不可撤销 closeIntent，记录第一次请求时间，立即停止新普通业务与 bypass 准入；重复请求复用同一关闭收据。
2. 先到原因保留；Shutdown 可覆盖普通关闭原因用于观测；Kill/OwnershipLost 为更强终态，覆盖普通原因，但从不把对象重新打开。进入 Destroy 后原因冻结。
3. 不抢占已分配的操作；接收 completion 后决定下一步。取消 FIFO 内未分配的 RPC/Connect/Tick，保留已经确认接纳的 Cast/User/Stream。这样 Cast 不会因 fire-and-forget 已响应而静默丢掉。
4. bypass 归零后在 worker 上调用 BeginDestroy；没有 stream 时立即进入封口。Halting 开始计时，不把等待 bypass 的时间算成已经排空 stream。
5. manager 收到接收完毕事件或发现 halting deadline，先转 Sealed、唤醒所有等队列空位的发送者，然后处理余下队列。持续到来的流量无法扩大这个已封闭集合。
6. 队列与在途业务均完成、bypass=0、stream transport 收尾条件满足后，进入 WaitingDestroy。
7. 获得名额后发唯一 Destroy 指令；等真实返回/被 recover 的 panic 后处理 DestroyDone，再按身份删除 registry、完成 close receipt、允许同 key 新建。

BeginDestroyTimeout 限制的是 stream 接收窗口，**不是“3 秒内必定 Destroy 完”**。已接纳消息处理、bypass、业务回调、等待名额和 Destroy 本身都可能更久。正常路径不因等太久就误称对象已销毁。

### 6.2 只限制真实销毁，不等一批

manager 持有普通整数 `destroyInFlight` 和按 ready 时间排序的等待队列。仅能执行 Destroy 的条目才在 ready 队列：无普通 inFlight、无排队业务、bypass=0；Kill 的 frozen inFlight 是 §9 的例外，已由 manager 接管其完成记录。

```text
limit = 3

A: Destroy --------------------------- done
B: Destroy ---- done
C: Destroy -------- done
D:              Destroy ---- done
E:                       Destroy ----- done

Each completion frees one permit immediately.
```

配额从 manager 授予 Destroy 到收到 DestroyDone 都占用。普通销毁、无效 Init 成功对象的清理、Kill 清理共用同一预算；stream 排空和等待 bypass 不占预算。授予后先处理结果再补下一个，无按批次的 barrier。

WaitingDestroy 仍可串行 Refresh。若它正执行 Refresh，不预占 Destroy 名额；到其 completion 后再加入/恢复 ready 队列。每轮至多派一个待处理 Refresh，然后必须重新检查 Destroy 就绪，防止不断续锁占住阶段。

长尾 Destroy 占一个名额，其余名额继续周转；全部名额都永久卡住时，后续 Destroy 必须等待。超时只能告警/结束调用者等待，**不能释放仍在执行的名额**，否则硬并发上限再次失效。

### 6.3 Destroy error/panic 的最终语义

- 框架不因用户 Destroy error/panic 重试业务 Destroy，也不因此恢复 worker、让 Stop 返回业务错误或保留活对象。
- dispatcher 分步保护：每条 stream 的 Close、用户 Destroy、释放分布式锁分别 recover/记录结果；某一步出错不跳过后续步骤。
- ManagedObject.Destroy 的普通 error 和逃逸 panic 由 runner 记录，最终仍向 manager 发 DestroyDone。自定义 ManagedObject 必须遵守资源清理契约；框架不能替它推断如何释放外部资源。
- “Destroy 完成”指清理操作已结束、必要步骤已尝试，不等价于数据库已成功保存或远程锁 Release 必定生效。错误策略是用户要求的设计选择。
- 注释改成“至多一次调用；用户在内部做需要的重试/recover/补偿；返回 error/panic 被记录但不延长生命周期”。幂等仍可作为业务实践，不能再解释成框架会重试。

### 6.4 删除顺序

正常和 Kill 路径均满足：`seal → settle accepted tasks → Destroy finished → delete matching generation → close receipt`。删除、名额归还、generation 终态在一次 manager 事件处理中完成，处理完才服务下一次创建。

被取消/失败的任务结果由 manager 持有，不依赖旧 runner 最后的 `drainTasks`；不存在“先删 map，再寄希望于一个已卡死的 goroutine 回来清队列”。所有迟到事件核对 ref/operation ID，不能删除新代次或再归还名额。

## 7. 主动退出：内部错误信封与 Tick 返回值

### 7.1 编码

复用标准 `google.rpc.ErrorInfo`，不依赖错误文本，不新增私有 protobuf。仅识别下列完整组合：

| 指令 | 外层 status code | ErrorInfo.Domain | ErrorInfo.Reason | Metadata |
|---|---|---|---|---|
| 主动退出 | `codes.Aborted` | `hive.worker` | `WORKER_EXIT` | `version="1"`，`resultCode` 为原始业务 status code 的十进制数字 |
| Init 退避 | `codes.Unavailable` | `hive.worker` | `INIT_BACKOFF` | 同上，再带正整数十进制 `delayNanos` |

外层 status 的 message 和其他 details 保留原始业务 status 内容；只替换 code，并追加这一条保留域 ErrorInfo。`resultCode` 恢复客户端应看到的 code。采用固定外层 code，是为了严格区分内部协议和普通业务错误，也允许把“成功后退出”编码成非 OK 内部信封。

`ExitWorker(nil)` 的 resultCode=OK，解包后对客户端仍为成功，Run 返回的 Value 保留。`ExitWorker(err)` 解包后返回原业务错误。如果业务明确选择 `ErrRetry`，客户端仍可能重试；仅仅请求退出**不自动增加 RetryInfo**，避免已经产生副作用的 RPC 被重复执行。

InitBackoff 的 TTL 也不使用 RetryInfo 编码：负缓存时间是服务端策略，不是客户端重试许可。原业务错误已有的非控制 details（包括 RetryInfo）在正常大小下保留，其客户端语义不变。

### 7.2 辅助函数签名与精确定义

拟放在 core，供业务、middleware 和可替换 manager 共用：

```go
func ExitWorker(resultErr error) error
func BackoffInit(initErr error, delay time.Duration) error

type WorkerDirective struct {
    Kind  WorkerDirectiveKind
    Delay time.Duration
}

func DecodeWorkerDirective(err error) (
    directive WorkerDirective,
    resultErr error,
    ok bool,
)
```

- ExitWorker 的 nil 有明确定义：本次业务成功并请求正常关闭，CloseReason 新增 SelfExit。
- BackoffInit(nil, d) 返回 nil；`d<=0` 返回原错误且不标记。有效 TTL 还受 manager 上限约束（§8）。普通 Go error 被转成 codes.Unknown，不能假装原 error 在网络上保留 errors.Is 身份。
- helper 对已经具有合法同类信封的错误重新封装时先解包再重建，避免累加 marker。不同指令叠加是使用错误，不允许同时“Init 退避且退出”；按 InvalidArgument 返回并记录诊断，不实施模糊指令。
- Decode 用 status.FromError 支持 `%w` 包装；校验外层 code、domain/reason、version、resultCode 范围、delay 是否可解析/溢出，以及唯一保留域 marker。nil/普通 status 不产生指令。
- 保留域 marker 畸形、冲突或未知版本时，不执行关闭或退避；以无 RetryInfo 的 Internal 返回并记 `directive_invalid`。其他 domain 的 ErrorInfo 和不认识的 Any 原样保留。
- 清除指令时在原 `status.Proto()` 克隆上只删除那条控制 Any、恢复 code；不要把所有 Details 解包后重新构造，否则会丢未知类型。原 message 不参与判定。

### 7.3 在哪里消费，哪里不可消费

1. RPC/Cast/User 的 Run 返回后，runner 将原始结果交给 manager；manager 在该 generation 上解析 WORKER_EXIT，写 closeIntent 后发布剥离标记的结果。
2. `ObjectI.Tick(int64, int64) error` 与 `ManagedObjectI.Tick(...) error` 一起改。dispatcher 原样转发 error；Tick 返回退出标记走同一条路径。普通 Tick error 只日志/指标，panic 转内部错误，不自动重试 Tick。
3. Cast 仍在准入成功后返回 ErrCast；后台 Run 的 error 必须交给 manager，主动退出有效，其他错误记日志，不能继续像旧实现那样直接 `_ = handler(...)`。
4. bypass 可以返回 WORKER_EXIT，但必须通过 release 事件进入 manager；release 事件中先关闭新准入，再递减 reservation、完成本次结果。不能由 caller 直接改 ManagedObject 或调用同步等待销毁。
5. INIT_BACKOFF **只在 Init 失败结果**中生效。业务 Run/Tick 返回它时，按上下文误用计数并返回解包后的业务错误，不影响 registry 的 Init 缓存。WORKER_EXIT 从 Init 返回时也不建立对象，其 Init 结果为 FailedPrecondition；不把内部 OK 信封当作 Init 成功。
6. 不从客户端 metadata、请求体或普通下游状态直接执行控制指令。标记仅由本地对象回调协议消费；框架所有对外结果出口先解包，不把保留域控制指令继续传播到别的对象。

此协议不改 RPC protobuf 或 stream Message 格式，但会改变本地 Go 接口。客户端继续按原业务结果决定是否重试，无须识别 WORKER_EXIT。

## 8. Init 失败与负缓存

### 8.1 Init 事务边界

manager 先登记 Initializing 条目、预留缓存预算，再启动 worker 的 factory/Init。相同 key 的请求只加入这一个代次的队列。Init 中收到 Kick/Stop/迁移时保存关闭意图，不移除占位、不启动第二次 Init。

ManagedObject.Init 的新契约：

- 成功时 Object 非 nil，初始化和锁取得已完成；结果通过事件发布后才可用。
- 失败时，已取得的框架资源必须完成回滚尝试后才能返回。dispatcher.Occupy 增加覆盖普通错误、panic 和 nil object 的统一回滚边界。业务 Init 自己负责其内部打开资源的失败清理。
- factory 返回 nil、Object()==nil、自定义 Init panic 都是独立的内部失败，不能冒充成功。若 Init 已成功取得对象/资源才发现包装对象无效，应走配额约束的清理路径，不提前摘除、不打开 bypass。
- 不在 Init 仍可能成功的情况下用超时摘除占位。没有可取消且确认停止的 Init，就不能安全重建。支持可取消 Init 可作为后续接口演进，不是本稿用来掩盖永久阻塞的机制。

InitFailed 事件处理时，manager 一次确定最终错误与是否缓存，封口并以相同错误完成所有已接纳任务，之后才移除 worker 记录。新命令要么被纳入失败前的接纳集合，要么看到缓存/新的状态；不再存在“第一批原错误、尾批 ErrObjectMoved”的两个 drain 窗口。

### 8.2 缓存内容、期限与容量

缓存键为 `(namespace, objectKey)`，值为去掉控制 marker 的不可变 status、原 RouteKey、到期时刻。它不持有 ManagedObject、业务对象、分布式锁或 goroutine。

TTL 从 manager 确认 Init 和回滚结束时起算，使用含单调时钟的 `time.Time`。有效 TTL 为 `min(requested, MaxInitBackoff)`，默认上限 10 分钟。超限会有指标，调用方不能把任意长输入误认为系统无上限承诺。

缓存未过期时 Dispatch 直接返回缓存错误，不访问 ObjectFactory、锁服务或 DB；TryDispatch/TryExecute 返回不存在。到期后**由下一次需要创建的 Dispatch 触发 Init**，到期定时器本身只删缓存，不主动重试。多个同时到达请求仍只有一次新 Init。timer 只是回收辅助，每次命中也检查到期，防止慢 timer 延长拒绝。

选择严格兑现已接受 TTL 的容量策略：`MaxInitBackoffEntries` 同时计入 **有效负缓存 + 正在 Init 的预留位**。每次缺失 key 准备 Init 前先预留一位；成功/无标记失败释放；带标记失败把预留转换为缓存。预算满时拒绝新 key 创建，返回 ErrObjectBusy（指标 reason=init_capacity），不去 DB 验证后再发现没地方缓存。

这样不需要缓存预算 CAS，也不需要满了之后偷偷放弃某个 hot key 的退避。代价是大量不同 key 的负缓存会暂时限制健康新 key 创建，列为需要确认的容量策略；已有 Running 对象不受影响。初始默认 10000，必须结合业务 key 数和错误分布压测。

单条缓存 status 默认最多 8 KiB。超过时仍保留 key/TTL，缓存结果降为同 code、固定简短 message 的 status，丢弃大 details，首批失败任务仍收到原本的解包结果，并记录截断指标。这是有意的缓存诊断降级，不以拒绝保存 TTL 换取内存边界。

### 8.3 生命周期交互

- 未标记的 Init error 不默认缓存；WrongNode、WrongFlag、普通 ErrRetry 不会因“看起来暂时失败”而长期留在本机。确实需要退避的错误由 helper 显式标记。
- 缓存有效期内 Kick/淘汰不偷偷清空缓存；它们没有活 worker 可销毁。Stop 清空缓存，但 manager 已停止新创建。迁移改变新请求归属，缓存只约束本 manager，本机的剩余 TTL 不传给另一节点。
- Init 期间 Stop，成功后直接关闭；失败时完成已接纳任务并释放预算，不再生成新的缓存。所有预留路径都要有唯一释放/转移分支。
- 拒绝期间没有 Refresh/Tick/Destroy，Exist=false、Count 不包含缓存；另外提供负缓存指标/诊断查询，不能用 worker Count 隐藏负缓存占用。
- 不把 TTL 到期后的新 Init 放回旧 worker“复活”；使用新的 generation，避免旧 stream/ref/事件在重试后变得有效。

## 9. Kill：接受冻结假设，但不让假设替代同步

### 9.1 适用范围与不可兼得的要求

如果要求被杀回调永不返回，同时又要求 Kill/Destroy 必须由同一个 worker goroutine 执行，则永远无法完成 Kill。这两项在逻辑上不可同时实现。本稿把 Kill 视为**显式的紧急执行权接管例外**；所有常规操作保持串行。

Kill 请求绑定 WorkerRef 和 operation ID。调用方确认该操作已经进入业务逻辑、永久冻结且不会恢复；manager 能验证 ref、操作种类和已开始标记，不能证明“未来永远不会醒来”。禁止仅凭一个普通超时自动 Kill。

可接管的在途操作仅为 RPC、Cast、User、StreamData、Tick 的业务执行部分。不能接管 factory/Init、BeginDestroy、Connect/Disconnect 的框架结构更新、Refresh、Destroy。Kill 在这些阶段返回 FailedPrecondition；正在正常 Destroy 时复用既有关闭收据，不再执行一次。普通空闲对象使用 Kick。

worker 在进入业务前发布 operation-start 事件；此前的框架状态更新必须已经通过 channel 交接完成。Start 是阶段标记，**不是冻结证明**。不得把已分配但尚未进入业务的 command 当成已冻结对象来销毁。

### 9.2 接管步骤

1. manager 检查身份/阶段，写 Kill 意图，关闭所有业务、bypass 准入，取消待处理 Tick/Refresh，不再向旧 runner 分配任何命令。
2. manager 以 ErrObjectMoved 完成尚未开始的任务；在途冻结任务的 Future 以无 RetryInfo 的 ErrExecutionAborted 完成，Started=true。若任务早已 completed，operation ID 不匹配，请求失败，不误杀下一操作。
3. 已有 bypass 仍必须自然归零；不因 Kill 绕过这一步。永久卡住的 bypass 不在用户给定的“串行业务冻结”假设内，不能安全忽略。
4. 保留原 registry 条目。待旁路退出后，把已发布的 managed 引用交给清理 runner；通过同一 DestroyConcurrency 预算执行 `Destroy(ForceKill)`，跳过普通 stream 排空窗口。
5. 清理 runner 只发 DestroyDone，不直接删 map/改计数。manager 按正常规则结束条目、归还配额、开放同 key 新代次。
6. 原业务 goroutine 仍然冻结，不能回收 Go 栈；记录 killed_orphan。新代次不复用它的任何队列/未来结果。若违反假设迟到 ExecDone，manager 按 operation ID 丢弃，既不触发新退出指令，也不删除新对象；这只能保护调度状态，无法撤回旧业务对数据库的写入。

### 9.3 为什么框架内部不需要销毁权 CAS

只有 manager 能把 phase 改成 Destroying，只有它能发出 Destroy grant；Kill 与普通关闭在同一事件序列中竞争，后到的请求看见既成状态即可。不存在 worker cleanup 与 caller 争抢同一字段的两个写者。

ManagedObject 在 Init 完成时通过 channel 发布；streams 等可变框架状态只由 worker 的连接管理操作修改，完成事件建立与 manager 的 happens-before。允许 Kill 的业务段不能再修改这些框架字段；清理 runner 从 manager channel 接收引用。因此其读取初始化和已完成连接管理状态有明确同步链，而不是靠“此刻看上去没有跑”。

**业务内存仍有额外限制。** 永久冻结本身不建立 Go 内存模型中的 happens-before。如果在途业务已经写过业务字段，但没有同步发布，另一个 goroutine 的 `Object.Destroy(ForceKill)` 去读写这些字段仍可能被 race detector 报错。用户的冻结假设足以简化框架仲裁，不能使任意业务 Destroy 自动安全。推荐 ForceKill 分支只处理已安全发布的资源，不进行依赖未完成业务状态的保存；否则只能使用只清理框架资源的紧急策略或重启进程。此取舍列入 §16 待确认项，本文不承诺无法实现的“任意业务对象 Kill 后全内存无 race”。

同样，业务冻结在其自己持有的锁上时，Destroy 再等该锁可能永久阻塞；不偷归还名额。Kill 不是通用 Go goroutine 取消机制。

## 10. stream：让两段式关闭的前提成立

### 10.1 代次绑定和入站背压

Connect 在 worker 上完成 OnConnect/注册连接，结果同时带本次 WorkerRef。streamToken 保存 ref 和该代次 handler；后续 Data/Disconnect 只能 DispatchTo(ref)，不允许按 key 重新匹配。

stream 与 RPC 的队列满策略不同：RPC 可立即 ErrObjectBusy；已有 stream 不把 Busy 当作“记日志后继续 Recv”。token 的 Handle 等待有空间再投递，未成功前保留当前消息，不读取下一条，令 gRPC 流控把背压传回发送方。

不用在 manager 再建一条无上限的等待消息队列：一次准入判定若发现满，连同 Busy 返回当前条目的 `spaceChanged` channel；这一读取与满判断在同一事件内。Pop 或 Seal 时 manager 关闭该 channel 并换新。stream caller 等待它、connection ctx 或 manager done，然后重新申请。这样没有“先查满、错过唤醒、永久等待”的窗口。每连接最多持有一条尚未接纳的消息；成功获得 Future 后绝不重新提交该消息。

这个等待只适用于正确 generation 且仍允许该 stream 投递的阶段。封口、Kill、连接取消后必须返回错误、终止接收；不能重试到新代次。`core.StreamHandler.Handle` 改为返回 error，使 `stream.Server` 能终止并携带错误状态，不再只能写日志。

### 10.2 接收结束与业务排空分离

```text
Recv message --> wait for admission --> Future recorded --> Recv next
                                                        |
Recv EOF --> close RecvDone --> wait last accepted Future
                                       |
                                       v
                          Disconnect if still applicable
                                       |
                                       v
                              return stream handler
```

RecvDone 必须在“所有已接收消息均完成准入决策”之后关闭。它只让 manager 知道可以封口，不能直接结束 transport。由于同一 stream 的普通任务 FIFO，等待最后一个已接纳 Future 完成，即可知道该 stream 先前的已接纳业务都已完成；业务内同步 Send 也已经返回。

token 的 lastFuture 只由接收 goroutine 持有。自然 EOF 路径由该 goroutine 等最后结果、尝试 Disconnect，再通知 Server.Stream 主体返回。新增 `StreamHandler.Drain(ctx) error` 表达这一步，token 可用最后 Future 实现；无消息则立即完成。

本地强制 Close/超时/网络取消走另一分支：Server.Stream 主体及时返回以终止底层 gRPC，不能为了等 RecvDone 或 Disconnect 而形成“等 handler 返回才能解阻 Recv”的环。接收 goroutine 通过连接取消结束背压/Drain 等待；该分支不与接收 goroutine 并发读写 token.lastFuture，也不从另一 goroutine 调用用户 Disconnect。Destroy 负责资源兜底。

Disconnect 仍不是必达业务回调：封口之后可返回 ErrHalting/ErrObjectMoved 并跳过，它不是排空屏障。尾部消息的 Future 才是已接纳任务的本地完成凭据。

### 10.3 HALTING 发送不能卡住 BeginDestroy

`ManagedObject.BeginDestroy(ctx)` 在 worker 内只切换状态、复制 streams 引用快照、启动有限的 transport 通知工作，必须快速返回 done。异步部分不读取或修改 managed.streams/halting/user object。

为 ServerStream 增加明确的 `BeginHalting(ctx) <-chan error` 能力：幂等启动一次 HALTING 发送，不在 worker 内等待发送 mutex 或 gRPC 流控。底层 HALTING/Send/CONNECTED 仍使用同一发送串行保护，辅助发送者只持不可变消息；不能绕过 gRPC 的 Send 并发约束。

deadline 必须联动 transport abort：在独立于阻塞 Send 的路径观察 ctx，超时调用连接 Close，使 Server.Stream 主体返回并取消底层 RPC，从而最终解阻 Send/Recv。仅让等待者返回 context.DeadlineExceeded，而让 Stream handler 继续等待业务排空，是不够的。等待发送锁的辅助者拿到锁后先检查 ctx，已终止则不再发送旧消息。

接收窗口正常完成后，解除该窗口的超时监视，不因清理 waiter/timer 而取消 transport；正常 EOF 后仍要给已接纳业务及其回复排空。用于回收辅助者的取消与“窗口真的超时/显式强关”要区分原因。已接纳 StreamData 不因连接 ctx 后来取消而在调度层静默跳过：正常封口继续调用一次业务 handler，Kill/丢锁则明确以错误完成。

实现可保留当前发送 mutex，在每条正在关闭的 stream 上使用一个发送辅助者和可取消的通知等待；不需要为每个普通消息启动 goroutine。资源上限受连接数约束，发送 helper 必须被 transport abort 最终收回。禁止从辅助者执行用户 callback。

CONNECTED 要先于 HALTING：当前自动确认在 Connect task 返回之后的 server goroutine，存在被紧接着 BeginDestroy 超过的窗口。新 adapter 必须在 Connect 生命周期操作内完成“已确认或自动确认”的排序，再对 manager 报告 Connect 完成；其发送失败使 Connect 失败并清理注册，不能发布已连接 token。

### 10.4 能承诺与不能承诺的消息可靠性

正常迁移中，在客户端配合 CloseSend、连接无故障且排空不超时的前提下：最后一次 admission 先于 RecvDone，RecvDone 先于 Seal，Seal 后排空已接纳任务，之后才 Destroy。因此不会因 worker 关闭丢弃已接纳的 StreamData。

超时/Kill/网络故障可能使未接纳的传输消息或已经开始的消息结果不确定。返回终止错误并记指标；没有逐消息 ACK/重放，就不能把 Client.Send(nil) 提升成“业务必定完成”。即便更改服务器排队机制，也无法消除这一协议边界。根 README/stream 注释中超出此边界的保证须一起收紧。

## 11. manager 事件循环与返回时机

### 11.1 事件处理表

| 事件或 API | loop 中做什么 | API 何时返回 / 谁等待 |
|---|---|---|
| Dispatch/TryDispatch/DispatchTo | 路由、状态、缓存、容量校验；登记 envelope | 准入决定后返回 Future 或 error，不等业务 |
| TryExecute reserve | 验证 Running，增加 reservation，回 immutable view | caller 在获准后运行；完成/退出用可靠 release 事件；不重入 manager 的业务执行 |
| InitDone/ExecDone/BypassDone | 校验 ref/opID，处理错误指令，更新状态/活跃时间，resolve 结果 | runner 不等别的 worker；未来结果等待者由 done 唤醒 |
| Kick | 当前目标代次 latch closeIntent | 返回 close receipt；仅保证意图已生效，不代表 Destroy 结束 |
| Kill | 检查 §9 条件，冻结调度与完成记录，安排接管 | 返回 receipt 或明确错误；不在 loop 内运行 Destroy |
| CheckAndKickObjects | 创建一次扫描，以固定 predicate 标记不属于本节点的已存在目标 | 扫描完成、全部目标意图已记录后返回 receipt；等待对象完成在调用方执行 |
| RingUpdate | 更新当前只读路由视图/epoch，启动或推进迁移扫描 | ack 只表示视图已安装、扫描已安排；不等待 Destroy |
| Tick(shard, round) / timer | 按 shard 对 Running 对象尝试把 Tick 加到普通 FIFO | 调度机会处理完返回；不等 Tick Run；报告/计数 queued、coalesced、full、closing |
| RefreshDue | 给有对象且未进入 Destroy 的条目设置一个 refreshPending | 不等锁 I/O；由该对象 runner 串行执行 |
| EvictDue | 从 manager 的活跃索引挑选仍符合条件的目标，latch IdleKick | 只完成选择/关闭登记；不等批量销毁 |
| HaltReady / deadline | 原子关闭 stream 准入，进入 Sealed | 等待者只发事件；loop 继续处理其他对象 |
| DestroyDone | 验证 grant，结束条目、归还名额、发收据 | 每个完成立即补位 |
| Stop | 设置全局 Stopping，禁新普通业务/创建/bypass，停止业务 Tick/淘汰，开始全量关闭扫描 | **关闭准入屏障建立后即返回**；不是 bounded verify |
| WaitStop / WaitStopped(ctx) | 不在 loop 中阻塞；等待共享 stopped 完成信号 | 真正收尾完才成功；ctx 超时返回未完成报告，不撤销关闭 |
| Exist/Count/诊断快照 | 由 loop 读取/复制 | 返回某次事件处理时的精确快照；不得把 map 指针暴露给调用方 |
| IterateShard（若保留兼容形状） | 获取不可变 ref 快照 | 在 caller 上调用 fn；提供的 dispatch 使用 DispatchTo(ref)，不捕获裸 worker；返回仅表示遍历结束 |

生命周期 API 的拟议返回形状为 `Kick([]ObjectKey, CloseReason) (CloseReceipt, error)`、`Kill(WorkerRef, operationID) (CloseReceipt, error)`、`CheckAndKickObjects(predicate) (CloseReceipt, error)`。Kick 的 key 在 manager 处理事件时解析成当前代次：不存在的 key 得到已完成的空收据，Initializing 上保存意图，Closing 上复用原收据；它不是持久的“禁止这个 key 今后创建”命令。需要精确操作某一代次时必须使用绑定 ref 的控制入口。Kill 的陈旧 ref/opID 返回 FailedPrecondition，不对新对象产生副作用。

Tick/Refresh 的 shard 参数越界返回 InvalidArgument；Tick 返回调度报告而非业务执行结果，manager 已完全停止时返回 ErrClosing。Stop 本身无 error，重复调用在屏障已建立后立即返回；WaitStopped(ctx) 返回 StopReport 和等待 error。完全停止后的 Exist=false、Count=0、IterateShard 为空；不能再向已经退出的 loop 发送请求并永远等待。

`CheckAndKickObjects` 的 predicate 必须是快速、纯计算、不可回调 manager 的路由判断；框架使用不可变 ring 快照构造它，不能捕获会变化的 `om.IsMe`。若开放自定义 predicate，捕获 panic 并返回失败/已处理目标收据，已记录的关闭不会回滚。业务回调不在 manager 内执行。

### 11.2 路由变更如何不丢对象

保留 hashring 现有“容量 1 + last 合并 + 可取消阻塞投递”的机制：`hashring/hashring.go:228-237,255-263`。它保证最新状态最终可达，**不保证每个中间环都被处理，也不保证每次收到的就是当时最新环**；旧环仍可能在缓冲中。

ObjectManager.Start 改成轻量桥接：从 channel 取一份固定快照，先发布给 Occupy/WhereIs 查询，再可靠送入 manager RingUpdate 并取得安装 ack；继续接收下一份。取消时调用 Stop，不等待其 Destroy 完成。续锁定时与迁移等待都移出这个桥接循环。

manager 安装视图和执行扫描均串行。扫描按小块推进，不在持有一个外部 map 锁时等待。成员索引可用按 generation 创建顺序追加的链表；扫描保存下一节点和开始时的 generation 上界。删除节点时由同一个 loop 修正指向它的扫描游标，避免跨步删除导致漏掉链表余部；新建代次超过上界，不混进原来的目标集合。CheckAndKick 的收据只覆盖其扫描开始时仍存在的目标代次，未来新建的准入规则由当前路由视图负责。

扫描过程中每次新建和每次 InitDone/派发业务前，都重新校验当前路由及全局 Stopping。由此：

- 在旧环下已开始 Init 的对象有登记条目，会被关闭请求或 InitDone 时的最新视图检查拦住。
- 新环发布后才开始的 Occupy 自己也会检查新快照；它不能因 manager 尚未处理该事件就在错误节点成功开放业务。
- 扫描期间新建的对象使用新视图准入，不能落在“刚扫描完的桶”的空隙里。
- 新环再来时可合并尚未开始的扫描工作，最终以最新视图收敛；已经 latch 的关闭不因环又回到本机而撤销。
- 相同 route 的调用始终使用该 generation 记录的 RouteKey，不让 key 相同、route 不同的请求重写归属。

关闭上游 ring source 时应把已关闭 channel 置 nil/退出桥接，不能对 closed channel 无限 `continue` 忙转。

### 11.3 Tick、淘汰与续锁

manager 用单调时间调度周期，shard 数只用于摊平扫描，不再暗示并发 map 的锁桶。Tick round 从 0 开始，来自 manager 的全局周期；新对象可以从较大的 round 开始，执行过的 round 不回退，nowMilli 是调度时墙钟时间。漏拍后推进到当前轮次，不补跑一大串历史 Tick；用户不能按 Tick 次数推导精确经过时间。若保留外部 Tick(shard, round)，只在关闭内部 TickDuration 时使用，并按 shard 拒绝重复/倒退轮次，不让两个轮次来源互相干扰。

不直接复用 `internal/ticker` 的“满则丢分片号”通道来做关键续锁，因为它确有丢弃分支（`internal/ticker/ticker.go:83-90`），且极小 duration/shards 可能使 hashTick 的间隔为 0（`:57-61`）。可复用经验证的分片计算思路，在 loop 内以 timer 和持久游标调度；配置校验避免零间隔。

淘汰维护 manager 私有 LRU/lastActive；使用标准 `container/list` 即可，不把现有带 mutex 的 internal/evictor 扩展成复杂并发策略。新请求成功接纳、业务开始/完成、bypass 开始/完成可更新活跃时间；Tick、Refresh、拒绝请求不更新。候选在 loop 内再次验证 Running、普通队列为空、无在途业务、bypass=0，再 latch IdleKick。使用单调时间；关闭中对象不再反复成为候选，已安排关闭的数量从软容量目标中扣除。EvictMaxObjects 是回收目标，非精确的创建硬上限。

续锁新增显式入口/操作，不再借 IterateShard 的任意 task 闭包：

- dispatcher 向 manager 提供从 HoldFlagExpire 推导的刷新周期（TTL/4）；不再独立配置一份可能冲突的 RefreshDuration。
- `core.ManagedObjectI.Refresh() error` 在 runner 执行，dispatcher.ObjectManager.Refresh 传播结果。返回成功、明确丢锁、暂时 I/O error 三者分开。Stateless 是 no-op。
- Quiescing、Halting、Sealed、WaitingDestroy 均保持续锁；Stop 不能先取消续锁源再漫长等待销毁。
- 有多个 RefreshDue 时合并为一项待处理意图；业务队列满不会使其消失。普通阶段每次边界最多执行一个 Refresh，随后给业务机会；关闭/封口状态变更优先于下一业务派发。
- 明确 `pass=false` 转为 OwnershipLost 终态：停新业务/bypass，剩余业务以 ErrObjectMoved 完成，关闭 transport，等已有 bypass，按配额清理。新增 CloseReason.OwnershipLost，业务 Destroy 必须知道此时不能再当作仍有所有权而保存。
- I/O error 不等于明确丢锁，记录并按有限退避重新设置 pending；不能在 loop 内忙循环。默认重试间隔 `min(1s, refreshPeriod/4)`，保持正值。

串行 Refresh 无法越过永不返回的业务或 Destroy；**可靠入队不等于租约永远有效**。本稿不据此宣称解决锁 TTL 与长回调的全局一致性问题。后续如要求严格租约截止或存储 fencing，须独立设计，而不是在 worker3 中悄悄并发执行 Refresh。

### 11.4 Stop、等待收据与退出

Stop 的全局 Stopping 位由 manager 独写，它本身就是所有条目的有效 Shutdown 意图。全量扫描可以分块进行，但尚未扫描的条目在下一次准入/派发/InitDone 时也必须看到 Stopping，不能继续开放普通业务。重复 Stop 幂等。

Dispatcher 根 ctx 取消只转换为 Stop 事件，不直接取消已经开始的 manager 收尾。BeginDestroy 的排空 ctx 从仍有效的内部收尾生命周期派生，再叠加窗口 timeout；不能从已经取消的 d.ctx 派生，导致所有 stream 的排空窗口一开始就结束。

关闭收据绑定当次目标 generation，包含不可变目标集合及各目标完成信号；Wait(ctx) 在 loop 外等待。一个长尾只延迟该收据的“全部结束”，不影响其他 Destroy 补位。等待超时只报告 remaining/phase，不释放配额、不删 registry、不撤销请求。收据的完成信号可被多个 waiter 读取，不要求每次等待再建 goroutine。

新 WaitStop 的成功条件为：所有活条目终结、所有已接纳 Future 已完成、已登记 bypass 已退出、正常 runner/halting 辅助工作完成、manager 不再有待落实的收尾事件。随后关闭 stopped/done。Kill 的永久冻结 goroutine 不可能被 join；报告单独列出 killedOrphans，不能将其混在“仍待 Destroy 的对象”中，也不能宣称所有 Go goroutine 已退出。

`Dispatcher.Close()` 改成调用 Stop 并等待真实停止；另提供 `CloseContext(ctx)` 返回剩余报告。兼容无参数 Close 的默认等待可无上限；部署若有退出期限，应显式使用带 context 的版本。不能保留“verify 超时只记 Warn 然后返回成功”的含糊语义。

当 reply 和 manager done 同时就绪时，提交方法必须先检查已有准入 reply：已接纳的命令，其 reply 在 manager 开始执行任务前已发出，停止前也必然已发出。只有 done 后确实没有 reply 的命令才按未接纳返回 ErrClosing；避免任务已执行却向提交者返回“没接纳”。

## 12. bypass、halting 与 ScopedWaitGroup

worker3 不再让 bypass 运行 `WrapTaskWithHaltingCheck`。是否能执行在 manager reserve 时已经确定；发给 caller 的 WrapObject 是只含不可变 key 和已发布业务对象引用的 view，不暴露 ManagedObject 的 streams/halting。合法入场的 bypass 即使随后遇到关闭也允许完成，BeginDestroy 要等 reservation 清零。

```text
Worker Init writes
       |
       v
InitDone channel --> Manager reserves bypass --> admission reply --> caller
                                                                      |
                                                              Run finishes
                                                                      |
                                    Manager <-- release event <-------+
                                       |
                                 bypassCount == 0
                                       |
                                BeginDestroy command
```

这个顺序同时提供初始化发布和清理前的完成屏障。业务 panic 时 caller 的 defer 仍发送 release；manager 处理完 release 后返回本次失败结果。不能让 RPC ctx 到期代替 release：handler 没结束就仍计在途，不可销毁。

普通业务与 bypass 仍可能并发，甚至两个 bypass 也可能并发；“只读”方法若读取其他任务正在写的普通字段，也可能 race。业务必须使用不可变快照或自己的同步，这个事实在 `middleware/server/delegate.go:35-36` 已有相应约束，需把“只读即安全”的措辞进一步说清。

关于 ScopedWaitGroup 的最终结论：**当前源码没有证据支持继续报告旧 bug；worker3 不使用它，是因为 reservation 计数已经归 manager 单写，而非为了绕开一个未证实的缺陷。**

- Begin 只从 waitNone 开放；End 无条件设 waitEnded；End-before-Begin 无法重开：`algo/utils/syncx/waitgroup.go:128-135,190-195`。
- Inc、Done、Wait 的计数和完成 channel 均受同一 mutex，Done 的减计数/关 channel 不存在锁外窗口：`:160-185,208-223`。
- Wait 只在 End 后工作，多个等待者共享信号，取消不产生后台 goroutine：`:208-235`。
- 已有回归测试覆盖 Done 与新任务、End-before-Begin、完成写入可见性：`algo/utils/syncx/lifecycle_regression_test.go:34-130`；本次 -race 重复运行通过。
- Begin 的发布屏障只覆盖 Begin **以前**的写入，不保护之后的 halting 写；这正是旧 worker 使用范围不足。旧 worker 在 Init 失败后调用 End，再 Wait 现在会立即成功，而不是 README 中说的 ErrWaitNotEnded。

## 13. 跨包改动清单与兼容性

本稿推荐一次协调的 breaking 升级，worker3 **不能**在不改调用方的情况下塞进旧 `WithWorkerManagerCreator`。下面给出必要改动，不以“以后实现可选方法”假装本次需求已经闭合。若项目只能接受无 breaking 替换，需要另做范围缩减设计，不能沿用本文完整保证。

| 包/位置 | 计划改动 | 理由 | 兼容性 |
|---|---|---|---|
| `core/worker.go` | Task 改为返回结果的 Run + 框架 Future；新增 TaskKind/TaskResult/WorkerRef/CloseReceipt 等契约类型；ManagedObjectI.Tick 返回 error，新增 Refresh() error | manager 必须知道执行结果、独立完成被拒任务；精确区分 RPC/stream；明确控制操作 | **源码 breaking**，自定义 manager/factory/task 需迁移 |
| `core/object.go` | ObjectI.Tick 返回 error；新增 SelfExit、OwnershipLost 关闭原因；更正 Destroy 注释 | 主动退出、丢锁语义及“不自动重试 Destroy” | Tick **源码 breaking**；枚举追加需检查业务 switch，旧数值不重排 |
| `core/error.go` | 新增错误信封 helper/decoder；ErrExecutionAborted（无 RetryInfo）；内部状态/参数错误 | 区分主动退出、Init 缓存、已开始但被 Kill 的不确定结果 | 新 API 为增量；不改变现有 IsRetryableError 的客户端判定 |
| `provider/worker.go` | Dispatch 系列返回 Future；增加 DispatchTo；Kick/Check 返回 generation receipt；Kill 带目标 ref/opID 和 error；明确 Stop/WaitStopped；RefreshShard 是专用入口 | 接纳和完成分离，控制不丢，避免 stale ref、失败无反馈 | **源码及行为 breaking** |
| worker 构造/creator | New 校验并复制 Config，返回 `(*Manager,error)`；creator 可返回 error | 缺 factory、非法容量等在启动时失败，避免后台静默失败；不能修改用户传入配置 | **源码 breaking** |
| `dispatcher/dispatcher.go` | 转发新契约；Process/TryProcess 基于 Future 等待；提供绑定代次的 stream 投递；CloseContext | 避免 error callback 混合执行/通知；准确报告关闭完成 | **源码/行为 breaking** |
| `dispatcher/object_manager.go` | 环循环变桥接，捕获固定环快照；移除迁移完成等待和 Refresh ticker；Refresh 传播 pass/err；补 Init 回滚/nil/panic处理 | 不让一个迁移阻塞环消费、Stop 和续锁；反馈明确丢锁 | 内部主改；导出的 ObjectManagerI.Refresh 签名 **breaking** |
| `dispatcher/managed_object.go` | Tick error 透传；BeginDestroy 快速返回、异步 transport 通知；Destroy 分步保护并记录普通 error；bypass 不再使用此对象的 halting 读检查 | 修复生命周期/旁路 race、发送阻塞和错误丢失 | ManagedObjectI 实现需同步迁移；普通 halting 字段可继续只在 worker 使用，无需加 atomic |
| `middleware/server/delegate.go` | Run 返回 handler 结果，不自行管理 resultCh；Cast 保留业务 error；tryBypass 仅在未执行且不存在时 fallback；对外统一剥控制信封 | 退出先落状态再回 RPC；不重复执行业务；识别新增拒绝错误 | 普通 RPC wire 兼容，内部接口 breaking；Cast 仍准入后 ErrCast |
| `core/stream.go`、`dispatcher/stream_connector.go` | StreamHandler.Handle 返回 error，增加 Drain；token 持 WorkerRef、最后 Future；新增 ServerStream.BeginHalting(ctx) 能力 | 背压错误传播、代次绑定、等待尾部业务与回复 | 自定义 stream connector/server stream 实现 **breaking** |
| `stream/server.go` | Handle 满队列等待；RecvDone/业务 Drain/handler return 分离；强制取消路径不等业务；CONNECTED/HALTING 排序；发送辅助者 deadline 联动 abort | 两段式关闭成立所需的传输前提 | wire 格式不变，关闭/错误传播行为增强 |
| `stream/client.go` | 保持 HALTING/CloseSend 协议；收紧 Send 成功语义注释 | 没有 ACK 就不应承诺绝对处理完成 | 注释变化；不新增消息重试 |
| `middleware/client` | 不要求改 retry 算法；补“主动退出成功不重试、普通业务错误保留原语义”的集成覆盖 | 内部 marker 不泄露，避免扩大 retry 范围 | 无必须 breaking 改动 |
| `hashring/` | 保留现有投递机制；修正文档“取到永远最新”的过强表述；消费方处理 closed channel | 现有源码保证最终最新，不是丢弃中间已发送快照 | 无必须接口改动 |
| `internal/fifo` | 复用，不新增另一种队列；manager 单写使用 | 按需内存、有界背压 | 无改动要求 |
| `internal/ticker/evictor` | worker3 不再依赖其独立调度/锁；其他使用者保持现状 | 无须为 worker3 修改 streammgr 使用的共用工具 | 无改动要求 |
| `syncx`、`concurrenthashmap` | 不为 worker3 改实现；不把失效句柄问题归罪于容器 | 改的是状态所有权和投递契约 | 无改动要求 |
| 根及模块 README、Go 注释、示例、测试 | 同步新状态机和实际 guarantee；API 约束归符号注释；全仓 Tick/Task/mock/creator 调整 | 防止文档与实现继续分离 | 源码迁移工作量不可忽略；本任务不执行这些修改 |

将上表接口命名为 V3 并保留旧接口，可支持分阶段构建，但会增加 dispatcher 双协议分支。本稿不把双协议适配作为默认实现要求；不能用一个只能返回 error 的旧 Task adapter 声称完整支持 Future、代次和主动退出。

## 14. 配置与观测

### 14.1 拟议默认值

| 配置/参数 | 默认值 | 语义 |
|---|---|---|
| ObjectFactory | 必填 | 缺失在构造时报错 |
| QueueSize | 1024 | 每对象已接纳、尚未分配的普通任务总数，包含 Tick；不含 inFlight |
| QueueRetain | 64 | 空队列保留底层容量上限；首次 Push 初始分配沿用 fifo 的 8 |
| Shards | 377 | Tick/Refresh/扫描的逻辑分片；取代容易误解的 HashMax 名称 |
| SubmitBuffer | 1024 | 全局业务准入命令缓冲；不是已接纳任务数 |
| ManagementBuffer / CompletionBuffer | 256 / 1024 | 有界可靠事件入口；满则等待，不能静默丢事件 |
| EventBudget / ScanChunk | 64 / 256 | 每类事件和每步扫描的工作上限，保证其他类别进展；初版可为内部常量 |
| TickDuration | 0 | 关闭；开启时至少 1ms 且分片计算不能得到 0 时间间隔 |
| EvictDuration / EvictMaxObjects / EvictMaxIdleTime | 0 / 0 / 0 | 默认关闭淘汰；开启限制必须同时配置正检查周期 |
| EvictBatch | 64 | 每轮登记关闭的数量上限，不是 Destroy 并发 |
| BeginDestroyTimeout | 3s | stream 接收窗口，不是总生命周期上限 |
| DestroyConcurrency | 64 | 全 manager 真实 Destroy 硬上限，取代 DestroyBatch |
| DestroySlowThreshold / ControlSlowThreshold | 10s / 3s | 只用于观测，不抢回执行权、不释放名额 |
| MaxInitBackoff | 10m | 显式 Init marker 的最大有效 TTL |
| MaxInitBackoffEntries | 10000 | 负缓存 + Init 预留位的总预算；未标记失败默认不缓存 |
| MaxCachedStatusBytes | 8192 | 单条缓存错误大小上限，超限保 TTL、简化错误载荷 |
| Refresh 周期 | HoldFlagExpire/4 | 从 dispatcher 锁配置派生，不让用户重复设置 |
| WaitStopped / CloseContext deadline | 调用方 ctx | 无参 WaitStop/Close 真正等待完成，不设置伪成功的 verify 超时 |

构造时复制配置；负容量、0 DestroyConcurrency、溢出时长、开启淘汰却没有周期等返回明确配置错误。默认值通过 DefaultConfig 提供；不把用户显式无效值在后台悄悄改掉。Shards 不要求与 QueueSize/管理缓冲绑定。

没有可配置“控制队列容量 16”：每对象控制状态天生有界。也没有“Destroy 超时后释放配额”配置，因为它与硬上限冲突。

### 14.2 指标

建议新指标统一使用 `hive_worker3_*`，注入 Prometheus Registerer，在 New 中注册并明确复用规则，不在包 init 中与旧 worker 抢相同名字。核心 dispatcher/stream 指标继续复用原名。具体值由 manager 状态变更计数，避免 Init 与 Kill 交错造成 gauge 先减后加。

| 指标族 | 内容 |
|---|---|
| `workers{phase,ns}` | Initializing/Running/Quiescing/Halting/Sealed/WaitingDestroy/Destroying 数量 |
| `tasks_admitted_total{kind}`、`tasks_completed_total{kind,outcome,started}` | 本地任务账本；区分 success/business_error/refused/panic/killed |
| `admission_rejected_total{reason,kind}` | busy、closing、halting、stale、not_exist、init_capacity、init_backoff |
| `queue_length`、`queue_capacity`、`queue_wait_seconds` | 聚合的队列压力/内存；不要每 key 一个时间序列 |
| `tick_total{outcome}` | queued/coalesced/full/closing/canceled/executed/error |
| `control_wait_seconds{kind}`、`control_oldest_seconds{kind}` | close、refresh 等持久控制意图的年龄；Tick 不混进此指标 |
| `manager_event_lag_seconds{kind}`、`manager_turn_seconds` | 区分 manager 过载与单 worker 卡住 |
| `destroy_inflight`、`destroy_waiting`、`destroy_duration_seconds`、`destroy_total{outcome,reason}` | 配额实际使用、等待、长尾、error/panic |
| `bypass_inflight`、`bypass_drain_seconds` | 区分旁路阻塞关闭 |
| `init_backoff_entries`、`init_reservations`、`init_backoff_total{outcome}` | 命中、创建、到期、限额、TTL clamp、status 截断 |
| `halting_total{outcome}`、`stream_admission_wait_seconds` | EOF/timeout/abort；stream 背压 |
| `refresh_total{outcome}`、`refresh_delay_seconds` | success/io_error/lost/coalesced/stopped；从 due 到实际执行的延迟 |
| `kill_total{outcome}`、`killed_orphans`、`stale_events_total{kind}` | 无效接管、孤立 goroutine、迟到事件 |
| `close_remaining`、`close_duration_seconds{reason}` | 收尾进展，等待超时要有剩余阶段 |

label 只用有界枚举及部署可控 namespace；objectKey、generation、operation ID 仅进限量日志/trace。控制等待时间超过阈值表示值得调查，不能仅凭它断言故障：一个合法的慢业务 callback 同样可能推迟控制执行。

## 15. 不变量与测试设计

### 15.1 后续实现必须逐条验证的不变量

| 编号 | 不变量 |
|---|---|
| I01 | registry、队列、phase、closeIntent、reservation、配额与缓存预算只由 manager loop 写 |
| I02 | 同 key 最多一个未终结 generation；Init 在登记后开始；Destroy 完成事件处理前不允许重建 |
| I03 | 任何 envelope 恰处于 queued、assigned、completed 之一；Future 只被 resolve 一次 |
| I04 | 准入失败的 Run 调用数为 0；准入成功的 Run 调用数至多 1，未执行必须以错误终结 |
| I05 | 普通 runner 每对象最多一个操作 inFlight；生命周期、业务、Tick、Refresh 不重叠 |
| I06 | 已接纳普通任务保持同对象 FIFO；Tick 不能越过先入队业务；控制仅在操作边界插入 |
| I07 | closeIntent 一旦登记不撤销、不依赖唤醒次数；Init 返回、每次派发、Stop 扫描空隙均检查它 |
| I08 | Quiescing 后新 RPC/Connect/Cast/User/bypass 不准入；Sealed 后已有 stream 也不准入 |
| I09 | Seal 与入队在同一个事件序列裁决；Seal 后待处理集合有限，不随持续外部流量增长 |
| I10 | BeginDestroy 正常路径调用一次；其前 bypassCount=0；正常 Destroy 前无业务或 bypass 在途 |
| I11 | 正常 EOF 场景下，StreamData 准入先于 RecvDone，最后 Future 完成先于 transport 正常结束 |
| I12 | 所有 stream/保留的遍历投递/维护事件都绑定 generation；旧引用绝不投给替代对象 |
| I13 | `0 <= destroyInFlight <= DestroyConcurrency`；每次 grant 仅有一个 Done 回收，慢/超时不提前回收 |
| I14 | Kill 不提前删 map，不绕过预算；普通关闭与 Kill 不会调用两次 Destroy |
| I15 | Kill 仅可接管已确认永久冻结的业务段；不接管 Init/Refresh/Destroy/连接结构变更；业务内存限制另行满足 |
| I16 | Init 失败的同批已接纳任务收到确定的 Init 结果；缓存发布和旧条目退出间没有重试漏洞 |
| I17 | 有效负缓存 TTL 内不调用 factory/Init/锁；到期只按需重建，同 key 仍单飞 |
| I18 | `negativeEntries + initReservations <= MaxInitBackoffEntries`；每个预留恰好转移或释放一次 |
| I19 | worker/bypass 结果先决定生命周期指令，后对外完成；保留域 marker 不进入 RPC/stream 对外错误 |
| I20 | 只有未执行且不存在的 bypass 可以 fallback；业务错误、halting 或 panic 不会触发第二次 Run |
| I21 | 接受的关闭/完成/释放事件不能静默丢；通知信号与事实分离；多生产者入口不被直接 close |
| I22 | manager 不执行用户业务、锁 I/O、等待 Future 或等待 Destroy；任一慢对象不阻塞其他对象的管理 |
| I23 | Stop 建屏障后无新普通业务/创建，即使关闭扫描尚未经过其分片；续锁持续至每个对象进入 Destroy |
| I24 | WaitStopped 成功表示所有受管对象与已接纳任务收尾结束；ctx 超时不能伪装成功；killed orphan 单列 |
| I25 | Destroy error/panic 会记录，但不自动重试；stream Close/业务 Destroy/Release 各步骤错误不遮蔽后续尝试 |
| I26 | 截止判断使用单调时钟；业务时间戳可使用墙钟；时钟回拨不会延长缓存/关闭窗口 |
| I27 | sender cancel、manager done、准入 reply 竞态不会返回“未接纳”却执行 Run；缓冲回复/结果不因调用者离开而阻塞 loop |

上述安全不变量不等于无限资源、业务永久阻塞或进程退出时的活性保证。测试必须区分“没有完成”和“完成了两次/错误地报告未接纳”。

### 15.2 单元与可控交错测试

使用假时钟、显式 barrier、收据账本和可控 factory/ManagedObject，避免依赖 sleep 猜测调度。账本记录 submit ID、准入结果、Run 次数、Started、Future 终态；压力结束逐条核对 I03/I04，不只核对一个总数。

| 测试组 | 必须覆盖的交错/断言 | 对应不变量 |
|---|---|---|
| 全入口 × 全阶段矩阵 | Dispatch/TryDispatch/DispatchTo/Bypass/Stream/控制/查询；full、stale、stopping；error 无 Run | I02-I09、I12、I27 |
| 串行与 FIFO | Init/业务/Tick/Refresh/BeginDestroy/Destroy 入口维护并发计数；业务 A、Tick、业务 B 的顺序；控制可插队但不重叠 | I05-I06 |
| 封口压力 | 持续投递 RPC/Stream，deadline 到时 Seal；封口前已接纳 Stream 全处理；之后全拒绝；无尾部无限 drain | I07-I11 |
| 关闭请求可靠 | Init 卡住时连续 Kick/Stop/换环；管理入口满；最后没有后续 Tick 也能关闭；重复请求复用同一代次收据 | I07、I21、I23 |
| Destroy 补位 | 上限 2，A 永久阻塞、B 结束后 C 立刻开始；上限 1 卡住则后续不开始；所有来源包括 Kill 和无效 Init 清理 | I13-I14 |
| Destroy 异常 | 每个 stream Close panic、用户 error/panic、Release error；后续清理仍尝试，DestroyDone 一次，名额/map/指标正确 | I13、I25 |
| bypass | 在 Init 前拒绝；reserve 与 Kick 交错；panic 释放；关闭等已有调用；旁路内同对象请求在 closing 得到错误而非死锁；不存在 fallback 与业务错误的区别 | I10、I19-I20 |
| Init/backoff | success/error/panic/nil object、Init 中关闭；同批真实错误；TTL 前后并发单飞；预算满、已预留后失败、TTL clamp、超大 status | I02、I16-I18 |
| 错误协议 | nil 成功退出、原业务错误/RetryInfo/未知 Any、`%w`、畸形/重复/未知版本、错误场景 marker、Cast、bypass、Tick；解包后状态/响应保留 | I19-I20 |
| Kill | 已进入业务后永久冻结，不把它再放出来；Destroy 延迟时重建始终被拒绝；错误阶段拒绝；当前 operation ID 过期；已有 bypass 阻止 cleanup | I02、I14-I15 |
| 迟到事件 | 用合成旧 generation/opID 事件验证新对象不受影响，不能为了此测试让真实旧业务恢复访问对象 | I12、I14、I21 |
| Stop/等待 | Stop 与创建排队、InitDone、bypass release、管理入口满交错；多次 Stop/多 waiter；Wait ctx 超时后后台仍继续 | I21-I24、I27 |
| 路由扫描 | 新建在扫描前/中/后、旧环 Init 慢、连续 A→B→A 快照、最终事件无后继；每个 born generation 均被最新检查覆盖 | I02、I07、I12、I23 |
| 淘汰/维护公平 | 候选之后有准入、长 callback、只有 Tick、只有 bypass；维护持续到来不饿死业务或 Destroy ready | I05-I07、I22 |
| 时钟/通知 | 缓存 timer 延后、墙钟回拨、spaceChanged 同时 Pop/Seal、manager done 与 reply 同时 ready | I09、I17、I26-I27 |

### 15.3 集成、race 与性能验收

- 在真实 dispatcher + middleware + gRPC stream 上验证正常 RPC、Cast、bypass、退出标记和 Tick error；不能只在 mock ManagedObject 上宣称端到端闭合。
- 测正常 HALTING 后大量缓冲尾消息，每条都有序号；在队列很小时触发 stream 背压，证明没有 queue-full 静默丢弃。另测不读 HALTING 的 client、阻塞 Send、EOF 时最后回复、强制 Close 及时返回、CONNECTED 被关闭事件追赶。
- 旧 token 在同 key 重建后发 Data/Disconnect，断言新旧 handler 都不被错误调用；Disconnect 跳过时 Destroy 资源兜底。
- `go test -race` 覆盖框架所有正常路径和符合前提的 Kill，建议多次、`-cpu 1,4,10`；另设故意违反业务 bypass/ForceKill 同步契约的负例，不能把业务 race 混入框架通过报告。
- 对 manager 事件循环做模型/随机事件序列测试，账本核对不变量；有选择地删除 seal、代次比较、配额回收条件，确认相应测试能失败，防止测试只复述实现。
- 真实 Redis/发现服务集成核对旧 holder 的 Release 完成前本机不重建、换环时续锁仍被调度、明确丢锁不会继续运行排队业务。网络超时后的后端迟到命令单独标为分布式协议限制。
- 性能比较旧 worker/worker2/worker3：空闲对象 1万/10万的 heap+stack、单热点 key、1024 key 并行、纯准入吞吐、RPC 全链路 P99、manager 事件 lag、关闭 10万对象时新控制响应、队列突发后保留内存。分别统计普通与 -race 结果，不引用 worker2-dev 的数字作为 worker3 实测。
- 性能准入阈值应由业务 SLO 决定。若单 manager 核心在目标峰值下成为瓶颈，先优化批量搬运和减少复制；若需要多个 manager 分区，必须另做总 Destroy 配额、Stop 与路由屏障设计，不能直接加“分片 goroutine”后继续声称本稿的不变量天然成立。

## 16. 风险、已知限制与待拍板项

### 16.1 已知限制

1. **单 manager 是明确的 CPU/延迟汇聚点。** 这是减少锁和交错的主要代价，尚无 worker3 实测数据。所有生命周期正确性不能以“未来一定够快”作前提；扫描/事件预算与回压先成为契约。
2. **没有硬抢占。** 当前 Run、Init、Destroy、用户 bypass 可无限阻塞。关闭只能可靠登记和在边界推进；超时返回的是等待未完成，不能假装清理已结束。
3. **Kill 不回收 goroutine，也不能保证任意业务 Destroy 安全。** 框架元数据可无 race，业务冻结前未同步发布的内存仍需 §9 的约束；积累 orphan 需要进程重启回收。
4. **stream 端到端成功仍无逐消息证明。** 本稿修复队列/封口/代次/EOF 收尾，不提供 ACK、持久化或断网后的自动重放；超时强制关闭仍可能造成消息结果不确定。
5. **Destroy 完成与远端锁绝对释放不同。** 当前 holder 在同节点进程内复用（`dispatcher/object_manager.go:21-26,305,388`）；锁调用 error 后，后端迟到 Release 仍可能影响再次 Acquire 的同 holder。按 generation 保留 map 修复的是本进程提前重建，不是网络命令 fencing。若需要消除此风险，需每次占有唯一 claim/后端 fencing 的独立协议升级。
6. **续锁仍受串行回调时长约束。** manager 能保证调度不被迁移等待挡住，却不能保证业务或 Destroy 超过 TTL 时锁不失效；注册租约失效自我隔离约定仍须遵守。确认丢锁后的本地拒绝也不能撤回已经开始的旧写入。
7. **负缓存是本机保护。** 路由到另一节点、重启或显式运维清理不能享有原机剩余 TTL；缓存预算策略可能抑制其他健康 key 的首次加载，需观测和容量规划。
8. **其他实现必须兑现同一协议。** 自定义 ManagedObject.Init 的失败清理、BeginDestroy 快速返回、Destroy 资源步骤、对外 marker 剥离都是契约。worker3 不能自动验证任意第三方实现是否符合。

### 16.2 需要用户拍板的产品/兼容取舍

本文已按以下推荐值给出完整设计，不以待确认问题为由留下核心流程空白；进入实现前需要确认这些取舍：

| 问题 | 本稿采用的推荐方案 | 不接受时的影响 |
|---|---|---|
| 是否接受 Task/Future、Tick error、provider/stream 的协调 breaking 升级？ | 接受；以显式协议简化状态与完成语义 | 需要另做兼容设计并明确不能实现的能力，不能宣称只换 worker 包即可完成本需求 |
| 是否接受所有准入经过单 manager loop？ | 接受，先以正确性和单写模型落地，再以业务 SLO 压测 | 若要求维持旧并发 map 热路径，需要加入至少一层准入/封口同步并重新证明交错，不能只“补一个 fast path” |
| Kill 是否保留调用用户 Destroy(ForceKill)？ | 保留现有语义，但要求 ForceKill 分支只触碰已安全发布的业务资源；不符合者用仅框架清理或进程重启策略 | 若要求对任意业务实现也保证无 race，则必须选择跳过用户 Destroy 的紧急清理协议；冻结假设本身不够 |
| 是否接受 Destroy 永久占位和真实等待？ | 接受硬上限；超时只能告警/退出等待，不移除对象或借回配额 | 若要求“永不阻塞后续销毁”，就不能同时承诺实际并发硬上限；需单独讨论软上限风险 |
| Init 负缓存满时是否宁可拒绝新 key 创建，也不提前失效既有 TTL？ | 接受预留预算方案，默认 10000，过大 status 保 TTL 并简化载荷 | 若采用淘汰缓存/跳过缓存，必须把“TTL 内不再 Init”降为尽力而为 |
| 主动退出是否可伴随成功结果？ | 支持 ExitWorker(nil)，先 latch 再返回原成功响应；不自动触发 retry | 若只允许失败退出，可禁止 resultCode=OK，其他生命周期不变 |

本设计的核心取舍是把“谁决定接纳、谁决定关闭、谁完成结果”统一到 manager，把“谁运行对象代码”留给单对象 runner。它避免靠更多 atomic 修补跨 goroutine 的生命周期竞争，也明确暴露了单循环吞吐、接口迁移和无法抢占业务带来的成本。
