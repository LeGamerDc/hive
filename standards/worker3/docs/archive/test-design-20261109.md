# worker3 测试设计（工作稿）

> 工作缓存文件。对应 [design.md](design.md) 的不变量（INV-n）与投递契约（§5）。实现完成后测试本身就是文档，本文件可删除。

---

## 1. 原则

1. **断言契约，不断言实现**：测试只依赖 `provider.WorkerManagerI`、`Config`、`ManagedObjectI` 的行为；少量白盒用例（mailbox、manager 记账）放在单独文件里。
2. **用门闩制造交错，不用 sleep 猜调度**：所有「某回调执行到一半」的场景由测试替身的阻塞点控制；sleep 只用于语义下界（例如「TTL 内不得 Init」）。
3. **收据账本**：每个入队成功的任务登记一张收据，cleanup 时审计「恰好一次」；入队失败的任务若被调用立即判失败。
4. **`-race` 是断言的一部分**：所有用例都在 `-race` 下运行；findings 中的竞争场景（P4b、P5）改写为回归测试。
5. **每个修复点至少一个能在旧实现上失败的用例**：用 findings 的探针（P1–P7）作为回归，并对关键修复做一次变异检查（临时回退修复，确认用例失败）。

## 2. 分层

| 层 | 位置 | 内容 |
|----|------|------|
| 单元 | `standards/worker3/*_test.go` | 用测试替身 `fakeMO`，覆盖 mailbox、生命周期、manager 循环 |
| 组件 | `standards/worker3/integration_test.go` | stateless `dispatcher` + worker3 + `middleware/server`：主动退出、bypass、Kill、Destroy 日志 |
| 跨包 | `core` / `dispatcher` / `middleware/server` 各自的测试 | 信封编解码、`ManagedObject` 新行为、middleware 解包 |
| 集成 | `tests/integration`（真实 etcd + Redis + gRPC） | 现有 27 个用例切换到 worker3 全部通过；新增 e2e 用例 |
| 压力 | `standards/worker3/stress_test.go` | 随机操作 + 收据审计，`-race -count=10 -cpu 1,4,8` |
| 基准 | `tests/benchmark` 或临时包 | 每对象内存、Dispatch 吞吐、Stop 耗时，与 v1 / worker2 对比 |

## 3. 测试替身与工具

### 3.1 `fakeMO`（实现 `core.ManagedObjectI`）

可配置项（全部可选）：

| 字段 | 作用 |
|------|------|
| `initErr` / `initGate` / `initPanic` | Init 返回的错误、Init 阻塞直到门闩打开、Init panic |
| `beginGate` / `beginDone` | BeginDestroy 阻塞；返回的 done channel 由测试控制关闭（或返回 nil） |
| `destroyGate` / `destroyPanic` / `destroyErr` | Destroy 阻塞、panic、返回错误 |
| `closeReq` | 让 `CloseRequested()` 返回指定原因（模拟 middleware/Tick 的登记） |
| `tickErr` | Tick 行为（经 ManagedObject 消费的部分在组件层测） |

记录：每个回调的进入/退出事件（带 goroutine 无关的序号），用于**重叠检测**（INV-1）：任一时刻同一 `fakeMO` 上「进入未退出」的回调至多一个
（bypass 与被窃取的回调除外，测试中显式标注）。Init / Destroy 调用次数（INV-4）。

### 3.2 收据账本

```
ledger.Task(id) core.Task   // returns a task that records (id, err) on invocation
ledger.Accepted(id)         // enqueue returned nil
ledger.Rejected(id)         // enqueue returned an error
ledger.Audit(t)             // accepted: invoked exactly once; rejected: never invoked
```

### 3.3 等待与时间

- 等待状态变化用 `require.Eventually`（上限给足，例如 5s），不对上界做精确断言。
- 时间相关特性（halting 期限、退避 TTL、空闲淘汰、停滞超时）都用 50–200ms 的小参数；只对**下界**做断言（如 TTL 内 Init 次数为 0）。

### 3.4 测试挂钩（尽量少）

只在无法用门闩构造的交错上加包内挂钩（生产代码中为 nil）：

| 挂钩 | 用途 |
|------|------|
| `testHookBeforeCreate` | Dispatch 通过外层 `closed` 检查之后、拿桶写锁之前暂停：复现 Stop 准入竞态（INV-11） |
| `testHookManagerEvent` | manager 处理完一个事件（或一个桶的扫描）后回调：确定性地观察扫描进度与完成时刻 |

## 4. 不变量 → 用例

| 不变量 | 用例 |
|--------|------|
| INV-1 串行 | 并发 Dispatch / TryDispatch / Tick / IterateShard 到同一对象，重叠检测为 0；关闭流水线各阶段（halting、sealing、await-permit）中同样成立 |
| INV-2 恰好一次 | 投递 × 状态矩阵（§5）；压力测试（§12）收据审计；`IterateShard` 的 dispatch 被保存到回调外、在 worker 退出后调用返回错误且任务不被调用 |
| INV-3 标志不丢 | Init 阻塞期间 Kick / Stop / Kill → Init 返回后一定处理；worker 卡在任务中时多次 Kick + 大量 Tick（P2 场景）→ 放行后一定关闭；队列中有 1000 个业务任务时置 close → 下一项就进入关闭（标志先于队列条目） |
| INV-4 Destroy 恰好一次 | Init 失败 / 墓碑 → 0 次；正常关闭、kill 信号、窃取 → 1 次；窃取与 worker 自然醒来竞争 1000 次 → 每次恰好 1 次 |
| INV-5 摘除时机与身份 | Destroy 阻塞期间 `Exist == true` 且 Dispatch 得到 `ErrHalting`；Destroy 返回后才 `Exist == false`；旧 worker 收尾不删除新 worker（构造：墓碑到期被替换后 manager 的遗忘扫描删除失败） |
| INV-6 同 key 唯一 | Destroy 阻塞期间并发 Dispatch 同 key：工厂调用次数不增加 |
| INV-7 Destroy 并发 | `DestroyConcurrency=2`、20 个对象、Destroy 门闩：峰值恰为 2（P1 回归）；一个永久阻塞的 Destroy 不阻止其余 19 个完成；等名额的对象最终都拿到名额（不饿死；不断言严格顺序，codex 评审第 5 轮 B2）；等名额时被 Kill → 放弃等待、Destroy(ForceKill)、不占名额，随后其他对象正常拿到名额；陈旧唤醒（第 5 轮 A2，门闩）：halting 中停泊，生产者清掉 `parked` 后暂停、`done` 关闭、worker 排空进入 await-permit，再放行生产者发送 `notify` → worker 只是重新等待，Destroy 的 reason 不是 ForceKill、仍占名额；`done` 与 `notify` 同时就绪 → 同样不误判；kill 与令牌同时就绪（第 5 轮 A3，名额释放与 Kill 用门闩对齐）→ 走 ForceKill 并归还令牌，普通 Destroy 并发不超限；等名额期间 Kick / Tick / 淘汰建议不唤醒 worker（排队位置不变）；manager 已退出后仍在等名额的对象照常拿到名额，并发始终 ≤ 上限 |
| INV-8 halting 有界 | BeginDestroy 的 done 永不关闭 + 持续 TryDispatch 流量（P3 回归）：在 BeginDestroyTimeout + 单任务时长之后进入 sealing |
| INV-9 stream 尾部 | done 关闭之前入队的任务全部以 err == nil 执行，且早于 Destroy；之后的 TryDispatch 返回 `ErrObjectNotExist` |
| INV-10 bypass 排空 | halting 开始前进入的 bypass 阻塞 → Destroy 不被调用；放行后才 Destroy；halting 开始后的 TryExecute 返回 `ErrObjectNotExist` |
| INV-11 准入屏障 | `testHookBeforeCreate` 两种交错：Stop 先扫描 → Dispatch 返回 `ErrClosing` 且工厂未调用；创建先完成 → Stop 关闭并 Destroy 它。墓碑替换（codex 评审第 2 轮 A1）：停机扫描收集已到期墓碑 T、出锁后暂停（`testHookManagerEvent`），此时 Dispatch 走 `admit` → 返回 `ErrClosing`、工厂未调用，扫描随后按身份删除 T 成功；反向交错（`admit` 先替换）→ 扫描看到新 worker 并关闭它，`live` 在发布时已计入。manager 退出（2026-11-09）：停机扫描完成后 manager 立即退出（`done` 关闭），此时仍有对象在 halting / 等名额 / Destroy 中 → 全部正常完成，`WaitStop` 在 `live` 归零时返回；`live` 在 `closed` 置位之前就已归零 → 停机扫描完成后 `WaitStop` 返回；manager 退出后调用 `Stop` / `CheckAndKickObjects` → 立即返回。`allDone` 屏障（第 5 轮 A1，挂钩）：`admit` 在桶写锁内读到 `closed == false` 后暂停、`Stop` 置位、最后一个旧 worker 把 `live` 减到 0 → `allDone` 不关闭；放行后新 worker 被停机扫描关闭，`WaitStop` 在它 Destroy 之后才返回；有对象永久卡住时 `WaitStop` 在停滞超时后带剩余数量返回（不是误判完成） |
| INV-12 退避 | 策略用记录调用参数、返回值可编排的 fake。TTL 内并发 Dispatch：Init 0 次，全部拿到 Init 的原始错误；到期后并发 Dispatch：Init 恰好 1 次；预算满时按普通失败处理并计 `backoff_rejected_total`；停机中不生成墓碑；Init 阻塞期间 Stop 扫描登记关闭、随后 Init 失败 → 按普通失败退出，Stop 后 map 为空（墓碑与停机扫描的交错）；反复「创建墓碑 → Kick 结束退避 → 替换」后 `tombs` 计数仍等于 map 中的墓碑数；遗忘扫描与 `admit` 替换同一墓碑并发 → 只有一方成功、`tombs` 恰好减一 |
| INV-12 连续次数 | 连续失败时策略看到 1、2、3…；策略返回 0 时失败仍计数（「前 N 次立即重试」）；Init 成功后下一次失败重新从 1 开始；退避结束后超过 `InitFailureWindow` 无请求 → 记录被遗忘，下一次失败为 1；逻辑遗忘与物理回收解耦（codex 评审第 2 轮 A3）：停住 housekeeping，`forgetAt` 已过但墓碑仍在 map 中 → 下一次失败仍为 1；Init 在窗口内开始、窗口外才失败 → 延续为 `n + 1`（B2）；对已到期的墓碑再次 Kick → `until` 不被推后，逻辑遗忘时刻不变；无堆后的内存（原 A2 场景）：`MaxFailureRecords=1`、策略恒返回 0、同一 key 快速失败上千次 → manager 不持有任何旧 worker 引用，被替换的旧 worker 可被 GC（弱引用计数）；物理回收：`tombs > 0` 时没有请求的墓碑在一轮遗忘扫描内被删除（测试用缩短的扫描周期），`tombs == 0` 时不扫描；关闭周期扫描（白盒）时正确性不受影响——到期墓碑被下一次请求替换、`!isMe` 的被迁移扫描删除、Stop 后 map 为空；迁移 / 停机扫描删除后为 1；Kick 结束退避后再次失败为 `n + 1`；路由类错误（`ErrWrongFlag` 等）不调用策略、不生成墓碑；策略 panic → 按 0 处理并记日志；策略为 nil 时不生成墓碑；到期替换走 `admit`（`Compute`）：并发 Dispatch 中只有一个替换成功，其余在新 worker 上排队；「Init 开始」按 `admit` 提交时刻判定（在窗口末尾前提交、goroutine 推迟到窗口后才进入 Init → 仍延续） |
| INV-13 窃取后静默 | P4b 回归（无同步关系的 goroutine 调 Kill）在 `-race` 下无报告；被窃取的 worker 醒来后不再调用 `fakeMO` 的任何方法；任务包装内的框架前置 / 尾声写入见 §9。区分两类测试：符合「冻结直到 Kill 结束」前提的用例断言无竞争；回调与 Kill 任意竞争的用例只断言 worker / manager 状态与 Destroy 次数正确，不对业务状态做无竞争断言（codex 评审 B5） |
| INV-14 tick | worker 忙时 Tick 100 次 → 只执行一次、拿到最新轮次；tick 先于排队的业务任务执行；halting 中不执行；业务任务已满时 tick 照常执行（不丢）；Tick 每次耗时超过 tick 周期（第 5 轮 A4）→ 两次 tick 之间队列条目照常推进，续锁任务不被饿死；worker 卡在同一个回调中超过一个 `TickDuration` → `stuck_total` 加一、同一回调只报一次、日志带 key、`state`、`exec` 与已执行时长；Init 卡住同样计数；连续两次公开 `Tick` 不误报；codex 第 6 轮反例（周期 1s，Tick 耗时 0.8s、业务任务 0.8s，按交替规则执行）→ 不误报；`TickDuration = 0` 时不计 |
| INV-15 迁移后置条件 | `CheckAndKickObjects` 返回时，所有 `!isMe` 的对象 `CloseRequested` 已登记（白盒）或最终被 Destroy（黑盒）；`isMe` 的对象不受影响；`!isMe` 的墓碑被删除 |
| INV-17 单向通信 | 白盒：manager 的 inbox 只接收 `migrate` / `stop`（类型层面保证）；manager 退出后启动的对象收尾、Kill、Kick 全部正常（见 INV-11、INV-7） |
| INV-16 无竞争 | P5 回归改为走真实路径：stateless dispatcher + worker3 + `ObjectDispatcherUnaryInterceptor`，循环调用一个 bypass 方法的同时 `Destroy`，`-race` 无报告。`TryExecute(WrapTaskWithHaltingCheck(...))` 不再是合法用法（它只适用于排队任务），不作为回归用例（codex 评审 B5） |

## 5. 投递 × 状态矩阵

对 `Dispatch`、`TryDispatch`、`IterateShard` 的 dispatch、`TryExecute` 四个入口，逐一放到以下状态中，断言返回值与任务是否被调用（design.md §5 表格逐格对应）：

`init`（Init 阻塞）、`running`、`halting`（done 未关闭）、`sealing`（排空中，用阻塞任务停住）、`bypass-wait`、`await-permit`（名额被占满）、
`destroying`（Destroy 阻塞）、`finished`、被窃取、Init 失败（封口到摘除之间，用挂钩停住）、墓碑未到期、墓碑已到期、key 不存在、manager 已 Stop。

另测：业务任务已满 → `Dispatch` / `TryDispatch` 返回 `ErrObjectBusy`，而 `IterateShard` 照常入队并执行（不计入 `QueueSize`）；满时的快速失败不取 mailbox 锁（白盒）；队列恰好满时封口（第 5 轮 B1）→ 之后 `Dispatch` 得到 `ErrHalting`、`TryDispatch` 得到 `ErrObjectNotExist`，而不是 `ErrObjectBusy`；`IterateShard` 与业务任务交替投递时执行顺序与投递顺序一致；`Dispatch(nil)` 返回错误；
Namespace 含 `:` → `InvalidArgument`。

## 6. 生命周期用例

1. **Init**：成功后 gate 打开；失败时排队任务拿到真实错误（不是 `ErrObjectMoved`，P6 回归）、封口到摘除之间的 Dispatch 拿到同一错误；
   工厂 panic / Init panic → `ErrServerPanic` 且排队任务被完成；Init 期间到达的 close 先于任何业务任务被处理。
2. **running**：标志按 kill > close > advise > tick 的顺序先于队列条目处理；业务流量持续时 close 仍在下一项之前生效；回调中 `RequestClose` → 下一项之前进入关闭；`IterateShard` 任务不刷新 `lastActive`。
3. **halting**：gate 关闭；BeginDestroy panic / 返回 nil 视为完成；tick 丢弃；期限到达时即使队列非空也进入 sealing。
4. **sealing**：已接收任务全部执行；新 Dispatch 得到 `ErrHalting`。
5. **bypass-wait**：bypass 内同步 `Process` 同一对象立即得到错误、不死锁；超时打 Warn（用日志钩子或只断言不阻塞）。
6. **await-permit**：封口后 `IterateShard` 返回 `ErrObjectNotExist`、不执行；期间 kill → 放弃等待直接 Destroy(ForceKill)（见 INV-7）。
7. **destroying / finished**：Destroy 返回 error / panic → 只记日志，对象照常摘除、令牌照常取回、`objects` gauge 减一；整个收尾不向 manager 发送消息。

## 7. 主动退出

| 用例 | 层 |
|------|----|
| `CloseRequested()` 返回 true 后，下一项业务任务在 halting 中执行（被包装的 RPC 得到 `ErrHalting`），Destroy 的 reason 为 `Requested` | 单元 |
| 业务 handler 返回 `(nil, CloseObject(err))`：客户端收到还原后的 err（code / message / details 保持，不带信封）；对象随后被 Destroy(Requested) | 组件（middleware） |
| 业务 handler 返回 `(resp, CloseObject(nil))`：客户端收到成功响应 resp；对象随后被关闭 | 组件 |
| cast 方法返回关闭信封 → 对象被关闭 | 组件 |
| bypass 方法返回关闭信封 → 准入这次 bypass 的 worker 被置 close 信号并关闭，无数据竞争；bypass 在 `RequestClose` 之后 panic → 关闭信号仍被转发（codex 评审第 2 轮 B4） | 组件 |
| 用户 Tick 返回 `CloseObject(nil)` → 关闭；返回普通错误 → 只记日志 | 组件（dispatcher） |
| InitObject 返回 `CloseObject(...)` → `ManagedObject.Init` 还原后按 Init 失败处理（结果为 OK 时为 `FailedPrecondition`），策略看到的是还原后的错误 | 组件 |
| handler 原样返回下游的信封 → 本服务出口解包，不级联 | 组件 |

## 8. 跨包用例

- **core**：`CloseObject` 对 nil、普通 error、status error、已带 details（含 `RetryInfo` 与未知 Any）的 status、被 `%w` 包装的 status、
  已带信封的 error（不叠加）的编码；`DecodeCloseObject` 的往返（OK 还原为 nil，code / message / 其他 details 不变）、包装错误、畸形 / 未知版本
  （不执行、返回 `Internal`）、非信封错误（原样返回同一个值）；信封与 `IsRetryableError` 互不干扰。
- **concurrenthashmap**：`Compute` 的保留 / 写入 / 删除三种结果、key 不存在与存在两种输入、与 `Get` / `Filter` 并发时的原子性（`-race`）。
- **dispatcher**：`ManagedObject.mu` 只保护元数据（codex 评审第 2 轮 B1）：自定义 `ss.Close` 在 `Destroy` 中回调 `UnregisterStream`、`RegisterStream` 在 `destroyed` 后关闭 stream 时再回调 `UnregisterStream` → 不死锁；`BeginDestroy` 发送 HALTING 时不持锁。
  `Tick` 解包信封；`RequestClose` 先到先得；`Destroy` 三步独立保护（`ss.Close` panic 后锁仍释放）、用户 Destroy 的 error 被记录；
  `Occupy` 对 `(nil, nil)` 返回错误并回滚锁；`ObjectInit == nil` 时 `NewDispatcher` 报错。
- **middleware/server**：所有返回路径解包（委托、非委托、无 routeKey、bypass、cast、Dispatch 失败），非委托路径不执行指令；`tryBypass` 不再读 halting，
  P5 场景在 `-race` 下无报告。

## 9. Kill 用例

| 场景 | 期望 |
|------|------|
| worker 阻塞在业务任务中 | Kill 返回时已 Destroy(ForceKill)、已摘除；排队任务以 `ErrObjectMoved` 完成；放行后 worker 无任何新调用 |
| worker 阻塞在 tick / `IterateShard` 任务中 | 同上 |
| 窃取时有在途 bypass（bypass 阻塞） | Kill 等 bypass 返回后才 Destroy；Destroy 与 bypass 不重叠 |
| worker 停在 bypass-wait（bypass 阻塞）时 Kill | 不窃取；登记 kill 标志；bypass 返回后立即 Destroy(ForceKill)，不再等名额 |
| worker 空闲 | Kill 返回后最终 Destroy(ForceKill)，不经 halting、不占名额 |
| worker 在 Init 中 | Init 成功后立即 Destroy(ForceKill)，业务任务不执行；Init 失败则不 Destroy |
| worker 在 Destroy 中 | Kill 立即返回，Destroy 仍恰好一次 |
| 墓碑 | 退避结束（到期时间改为现在），连续次数保留；下一次 Dispatch 替换它重新 Init |
| Kill 与 worker 自然醒来竞争（循环 1000 次，回调在 Kill 前后随机返回） | Destroy 恰好一次，收据审计通过，`-race` 无报告 |
| 两个 Kill 并发 | Destroy 恰好一次 |
| worker 在 await-permit 中（名额被占满）时 Kill | 不窃取（没有在执行回调）；登记 kill；worker 离开等待、Destroy(ForceKill)，不占名额；`destroy_waiting` gauge 正确 |
| Disconnect 任务先 `UnregisterStream` 再在业务 Disconnect 中阻塞，未同步的 goroutine 调 Kill（codex 评审 A1） | `-race` 无报告 |
| Connect 任务阻塞在 OnConnect，Kill 完成后放行 OnConnect（违反冻结前提的「之后醒来」场景） | `RegisterStream` 看到 `destroyed`，关闭该 stream 而不登记；`-race` 无报告 |
| bypass 返回关闭信封时对象正被 Kill（窃取者在等这次 bypass），随后同 key 重建（codex 评审 A7） | 关闭只作用于旧实例，新实例不受影响 |
| P4b 场景（未同步的 goroutine 调 Kill） | `-race` 无报告 |

## 10. Destroy 并发与停机

- 名额：峰值、长尾不阻塞、申请顺序、慢 Destroy 告警（worker 的定时器，`destroy_slow_total`）、`destroying` / `destroy_waiting` gauge 数值正确。
- Stop / WaitStop：`Stop` 在所有对象登记关闭后返回（Destroy 门闩关闭时也能返回），之后 `Dispatch` 返回 `ErrClosing`；`WaitStop` 在全部 Destroy 后返回；
  有一个 Destroy 永久阻塞时 `WaitStop` 在 `StopStallTimeout` 后返回并记录剩余；`StopWaitMax` 生效；两者幂等、可并发调用；
  经 stateless dispatcher 的 `Close()` 有界返回。
- `WaitStop` 返回之后（codex 评审 A2 的场景，现由信号量保证）：`DestroyConcurrency=1`，A 的 Destroy 阻塞导致 `WaitStop` 停滞返回；随后 C 完成 halting——C 仍要等名额，
  普通 Destroy 并发始终 ≤ 1；放行 A 后 C 拿到名额；manager 早已退出也不受影响。
- 只有墓碑时 Stop：`live == 0`，Stop 仍等分块扫描删完全部墓碑后才回复；Stop 不会永久等待。
- 停机扫描尚未完成时 `WaitStop` 的停滞计时不开始；未扫描到的对象最终都收到关闭。
- `CheckAndKickObjects`：返回时不等待 Destroy（Destroy 门闩关闭时也能返回）；停机扫描进行中调用 → 在停机扫描完成时与 Stop 的等待者一起返回；manager 退出后调用 → 发送或等待回复阶段经 `done` 立即返回。

## 11. manager 循环其他用例

- Kick：活跃对象关闭；墓碑的到期时间被改为现在、下一次 Dispatch 立即重新 Init（连续次数保留）；不存在的 key 无副作用；
  manager 被一个长扫描占住、inbox 已满时 Kick 仍立即返回且关闭不丢（Kick 不经过 manager）。
- 自我补充的 `IterateShard` 任务（原 codex 评审 A6 场景）：一个任务在回调中再次 `IterateShard` 投递自己——它与业务任务按 FIFO 交替，业务持续推进；close 标志仍在下一项之前生效；sealing 之后投递失败，排空有限并进入 Destroy。
- tick 调度：`TickDuration` 开启后每个 running 对象在一轮内被置 tick 标志，轮次单调递增（shard 0 时加一）；关闭中的对象不被置位、不被唤醒。
- 淘汰：空闲淘汰；数量淘汰选最久未活跃；建议之后到达业务任务 → 放弃；队列中只有 `IterateShard` 任务 → 仍淘汰；卡在任务中的 worker 不被建议；tick 标志已置位不影响候选；tick 与 `IterateShard` 任务不刷新活跃时间；
  `evict_objects_total` 只统计真正开始关闭的。
- 失败记录遗忘：`forgetAt`（退避结束 + `InitFailureWindow`）之后无请求也会被扫描删除（`failure_records` gauge 归零）；`tombs == 0` 时 housekeeping 不扫描。

## 12. 压力测试

随机混合以下操作，持续 2–5s，多个 key（少量热点 + 大量冷 key），`-race -count=10 -cpu 1,4,8`：

`Dispatch` / `TryDispatch` / `TryExecute` / `IterateShard` / `Tick` / `Kick` / `Kill` / `CheckAndKickObjects`（随机 isMe）/ 随机 Init 失败（策略随机返回 0 或短 TTL）/ 最后 `Stop`。

审计：收据账本「恰好一次」；`fakeMO` 重叠检测；每个 Init 成功的对象 Destroy 恰好一次；Stop 后 `Count() == 0`、map 为空、goroutine 数回落。

## 13. 集成测试（tests/integration）

1. 把 `setup_test.go` 的 worker 构造切换为 worker3（以配置开关或构建标签保留 v1 选项），现有 27 个用例全部通过。
2. 新增：RPC 返回关闭标记后对象被重建；Tick 返回关闭标记；配置指数退避策略后 InitObject 持续失败：退避期内不访问后端、退避时长随连续次数增长、恢复后计数归零；Kill 卡住的对象后新请求恢复；
   迁移期间 dispatcher 事件循环不被阻塞（迁移进行中续锁仍按时派发）。

## 14. 基准与资源

| 指标 | 方法 | 目标 |
|------|------|------|
| 每对象常驻内存 | 2 万空闲对象，`runtime.ReadMemStats` 差值（堆与栈分开） | 堆 ≤ 1 KiB / 对象（P8 原型约 320 B；v1 约 10 KiB） |
| 空闲唤醒（发一个、等结果） | 同一对象 | 与 v1 持平（P8：1 核约 250 ns，8 核约 420 ns） |
| 热点对象闭环（P = 1 / 8 / 64 / 512 个调用方各自等回复） | 同一对象 | 与 v1 差距 ≤ 15% |
| 热点对象过载（队列满后紧密重试） | 同一对象，8 / 64 个生产者 | 不劣于 v1 的 2 倍；满时快速失败不取锁 |
| 多对象随机投递 | 1 万个对象 | 不劣于 v1 |
| Stop 2 万对象 | Destroy 空操作 | 不慢于 worker2 |
| 淘汰 / 迁移扫描 | 10 万、100 万对象的单次扫描耗时 | 记录，用于决定是否需要按桶分摊 |

## 15. 验收

- `p=standards/worker3 make lint` 0 issue；`p=standards/worker3 make test` 通过；改动涉及的 `core`、`dispatcher`、`middleware/server`、`standards/worker`、`standards/worker2` 同样通过 lint 与 test。
- `go test -race -count=10 -cpu 1,4,8 ./standards/worker3/...` 稳定通过。
- 覆盖率 ≥ 90%。
- `tests/integration` 切换到 worker3 后全部通过。
- 变异检查：逐个回退「halting 逐项检查期限」「窃取后静默退出」「封口后排空」「准入屏障复查」「Destroy 后摘除」「`IterateShard` 不计入 `QueueSize`」「关闭中不接受 close / tick 唤醒」，对应用例必须失败。
- 性能验收在 Linux 目标机上运行 §14 的基准（P8 的数据来自 darwin/arm64，只作参考）。
- 第 5 轮的交错（陈旧唤醒、kill 与令牌同时就绪、`admit` 已过 `closed` 检查未加 `live`、Tick 持续超时、满队列封口）必须用门闩或挂钩构造成确定性用例，随机压力测试不能替代。
