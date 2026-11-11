# worker3 测试设计（工作稿）

> 工作缓存文件。对应 [design.md](design.md) 的不变量（INV-n）与投递契约（§5）。2026-11-10 随设计调整同步（上一版快照在 `archive/test-design-20261109.md`），
> 并已按用户同日对 design.md §19 的两次答复更新（Kill 不等在途 bypass、关闭标记为进程内错误、`BeginDestroy` 不阻塞、streamToken 绑定身份；失败表不设上限、卡死日志带接口分类）。
> 实现完成后测试本身就是文档，本文件可删除。

---

## 1. 原则

1. **断言契约，不断言实现**：测试只依赖 `provider.WorkerManagerI`、`Config`、`ManagedObjectI` 的行为；少量白盒用例（mailbox、失败表、manager 循环）放在单独文件里。
2. **用门闩制造交错，不用 sleep 猜调度**：所有「某回调执行到一半」的场景由测试替身的阻塞点控制；sleep 只用于语义下界（例如「TTL 内不得 Init」）。
3. **收据账本**：每个入队成功的任务登记一张收据，cleanup 时审计「恰好一次」；入队失败的任务若被调用立即判失败。
4. **`-race` 是断言的一部分**：所有用例都在 `-race` 下运行；findings 中的竞争场景（P4b、P5）改写为回归测试。
5. **每个修复点至少一个能在旧实现上失败的用例**：用 findings 的探针（P1–P7）作为回归，并对关键修复做一次变异检查（临时回退修复，确认用例失败）。

## 2. 分层

| 层 | 位置 | 内容 |
|----|------|------|
| 单元 | `standards/worker3/*_test.go` | 用测试替身 `fakeMO`，覆盖 mailbox、生命周期、失败表、manager 循环 |
| 组件 | `standards/worker3/integration_test.go` | stateless `dispatcher` + worker3 + `middleware/server`：主动退出、bypass、Kill、Destroy 日志 |
| 跨包 | `core` / `dispatcher` / `middleware/server` 各自的测试 | 关闭标记的识别与还原、`ManagedObject` 新行为、middleware 的结果还原 |
| 集成 | `tests/integration`（真实 etcd + Redis + gRPC） | 现有 27 个用例切换到 worker3 全部通过；新增 e2e 用例 |
| 压力 | `standards/worker3/stress_test.go` | 随机操作 + 收据审计，`-race -count=10 -cpu 1,4,8` |
| 基准 | `tests/benchmark` 或临时包 | 每对象内存、Dispatch 吞吐、Stop 耗时，与 v1 / worker2 对比（worker2 的基线在移除它之前跑出并保存） |

## 3. 测试替身与工具

### 3.1 `fakeMO`（实现 `core.ManagedObjectI`）

可配置项（全部可选）：

| 字段 | 作用 |
|------|------|
| `initErr` / `initGate` / `initPanic` | Init 返回的错误、Init 阻塞直到门闩打开、Init panic |
| `beginGate` / `beginDone` | BeginDestroy 阻塞；返回的 done channel 由测试控制关闭（或返回 nil） |
| `destroyGate` / `destroyPanic` / `destroyErr` | Destroy 阻塞、panic、返回错误 |
| `closeReq` | 让 `CloseRequested()` 返回指定原因（模拟 middleware/Tick 的登记；原子量，可从任意 goroutine 设置） |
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
- 时间相关特性（halting 期限、退避 TTL、空闲淘汰、卡死阈值、停滞超时）都用 50–200ms 的小参数；只对**下界**做断言（如 TTL 内 Init 次数为 0）。
- 探测、淘汰、失败表清扫都由 manager 的定时器驱动；白盒用例通过包内入口直接触发一轮（`probeShard(shard, now)` / `evictOnce(now)` / `sweepFailures()`——清扫的时刻在表锁内采样，用注入的时钟控制），
  时间由测试传入，不等定时器、不依赖真实时钟。失败表的时钟可注入（包内 `clock func()`），用于验证采样发生在表锁内。

### 3.4 测试挂钩（尽量少）

只在无法用门闩构造的交错上加包内挂钩（生产代码中为 nil）：

| 挂钩 | 用途 |
|------|------|
| `testHookBeforeCreate` | Dispatch 通过外层 `closed` 检查之后、拿桶写锁之前暂停：复现 Stop 准入竞态（INV-11） |
| `testHookInAdmit` | `admit` 在桶写锁内读到 `closed == false` 之后、`live++` 之前暂停：复现 `allDone` 提前关闭（INV-11） |
| `testHookManagerEvent` | manager 处理完一个事件后回调：确定性地观察扫描完成的时刻 |
| `testHookBeforeNotify` | 生产者清掉 `parked` 之后、发送 `notify` 之前暂停：构造陈旧唤醒（INV-7） |

## 4. 不变量 → 用例

| 不变量 | 用例 |
|--------|------|
| INV-1 串行 | 并发 Dispatch / TryDispatch / Tick / IterateShard 到同一对象，重叠检测为 0；关闭流水线各阶段（halting、sealing、await-permit）中同样成立 |
| INV-2 恰好一次 | 投递 × 状态矩阵（§5）；压力测试（§12）收据审计；`IterateShard` 的 dispatch 被保存到回调外、在 worker 退出后调用返回错误且任务不被调用。**收尾不等错误回调**：Init 失败时队首任务在错误分支里永久阻塞 → worker 仍被摘除（`Exist == false`、`live` 已减），下一次 Dispatch 新建 worker 重新 Init；Kill（窃取与标志两条路径）时队首任务在 `ErrObjectMoved` 分支里永久阻塞 → Kill 照常返回、Destroy(ForceKill) 已执行、对象已摘除；放行后同一批里其余条目各被调用一次 |
| INV-3 标志不丢 | Init 阻塞期间 Kick / Stop / Kill → Init 返回后一定处理；worker 卡在任务中时多次 Kick + 大量 Tick（P2 场景）→ 放行后一定关闭；队列中有 1000 个业务任务时置 close → 下一项就进入关闭（标志先于队列条目） |
| INV-4 Destroy 恰好一次 | Init 失败 → 0 次；正常关闭、kill 标志、窃取 → 1 次；窃取与 worker 自然醒来竞争 1000 次 → 每次恰好 1 次 |
| INV-5 摘除时机与身份 | Destroy 阻塞期间 `Exist == true` 且 Dispatch 得到 `ErrHalting`；Destroy 返回后才 `Exist == false`；旧 worker 收尾不删除新 worker（白盒：对已被替换的 key 调用旧 worker 的摘除，新 worker 仍在） |
| INV-6 同 key 唯一 | Destroy 阻塞期间并发 Dispatch 同 key：工厂调用次数不增加；Init 失败的 worker 摘除前后并发 Dispatch：任意时刻至多一个 Init 在执行 |
| INV-7 Destroy 并发 | `DestroyConcurrency=2`、20 个对象、Destroy 门闩：峰值恰为 2（P1 回归）；一个永久阻塞的 Destroy 不阻止其余 19 个完成；等名额的对象最终都拿到名额（不饿死；不断言严格顺序）；等名额时被 Kill → 放弃等待、Destroy(ForceKill)、不占名额，随后其他对象正常拿到名额；陈旧唤醒（`testHookBeforeNotify`）：halting 中停泊，生产者清掉 `parked` 后暂停、`done` 关闭、worker 排空进入 await-permit，再放行生产者发送 `notify` → worker 只是重新等待，Destroy 的 reason 不是 ForceKill、仍占名额；`done` 与 `notify` 同时就绪 → 同样不误判；kill 与令牌同时就绪（名额释放与 Kill 用门闩对齐）→ 走 ForceKill 并归还令牌，普通 Destroy 并发不超限；等名额期间 Kick / Tick / 淘汰扫描不唤醒 worker；manager 已退出后仍在等名额的对象照常拿到名额，并发始终 ≤ 上限 |
| INV-8 halting 有界 | BeginDestroy 的 done 永不关闭 + 持续 TryDispatch 流量（P3 回归）：在 BeginDestroyTimeout + 单任务时长之后进入 sealing |
| INV-9 stream 尾部 | done 关闭之前入队的任务全部以 err == nil 执行，且早于 Destroy；之后的 TryDispatch 返回 `ErrObjectNotExist`；halting 中持续 `Dispatch`（模拟 RPC 洪峰）全部立即得到 `ErrHalting`、任务不被调用，同时 `TryDispatch` 仍能入队直到 `QueueSize`（Dispatch 不占容量） |
| INV-10 bypass 排空 | 正常关闭：halting 开始前进入的 bypass 阻塞 → Destroy 不被调用；放行后才 Destroy；halting 开始后的 TryExecute 返回 `ErrObjectNotExist`。Kill：bypass 永不返回时 Kill 仍然完成（§9），在途 bypass 与 `Destroy(ForceKill)` 重叠时框架状态在 `-race` 下无报告 |
| INV-11 准入屏障 | `testHookBeforeCreate` 两种交错：Stop 先扫描 → Dispatch 返回 `ErrClosing` 且工厂未调用；创建先完成 → Stop 关闭并 Destroy 它。manager 退出：停机扫描完成后 manager 立即退出（`done` 关闭），此时仍有对象在 halting / 等名额 / Destroy 中 → 全部正常完成，`WaitStop` 在 `live` 归零时返回；`live` 在 `closed` 置位之前就已归零 → 停机扫描完成后 `WaitStop` 返回；manager 退出后调用 `Stop` / `CheckAndKickObjects` → 立即返回；Stop 排在一次进行中的迁移扫描之后 → 迁移扫描完成后照常执行停机扫描。`allDone` 屏障（`testHookInAdmit`）：`admit` 读到 `closed == false` 后暂停、`Stop` 置位、最后一个旧 worker 把 `live` 减到 0 → `allDone` 不关闭；放行后新 worker 被停机扫描关闭，`WaitStop` 在它 Destroy 之后才返回；有对象永久卡住时 `WaitStop` 在停滞超时后带剩余数量返回（不是误判完成）。停机后失败表里有未到期的记录 → Dispatch 返回 `ErrClosing`（`closed` 先于查表） |
| INV-12 退避 | 策略用记录调用参数、返回值可编排的 fake。TTL 内并发 Dispatch：Init 0 次，全部拿到 Init 的原始错误；到期后并发 Dispatch：Init 恰好 1 次，其余在新 worker 上排队；**记录先于摘除**（白盒门闩，停在封口之后、摘除之前）：此时 Dispatch → 进入已封口的旧 worker 得到 Init 的错误；同一窗口内 Kick / Kill → 旧 worker 已结束、标志被忽略，但表中的退避被结束（摘除后的下一次 Dispatch 立即重新 Init）；摘除后 Dispatch → 准入查表得到同一个错误，工厂未调用；进入桶写锁之前的查表与 `admit` 内的权威判断给出相同结果；`Dispatch` 命中已有 worker 时不访问失败表（白盒：表非空时对已有对象连续 Dispatch，表锁的获取次数不变）；Namespace 含 `:` 的 key → `admit` 返回 `InvalidArgument`，工厂未调用、表不被写入；表没有上限：大量不同的 key 失败时每个 key 都有记录、各自退避；停机后 Init 失败不写表；Init 阻塞期间 Kick（或迁移扫描置 close）、随后 Init 失败 → 表中不留记录（已写入的被撤销），下一次 Dispatch 立即重新 Init；同样的场景但 Init 以路由类错误失败、且这次重试延续着一条旧记录（次数为 3）→ 旧记录也被删除，之后的失败从 1 计数（撤销在所有 Init 失败共用的收尾里）；没有登记关闭时，路由类错误不改动已有记录；跨过环更新的 Init（门闩：Init 阻塞 → `CheckAndKickObjects` 完成 → 放行并失败）→ 表中没有该 key 的记录 |
| INV-12 连续次数 | 连续失败时策略看到 1、2、3…；策略返回 0 时失败仍计数（「前 N 次立即重试」）；Init 成功后记录被删除，下一次失败重新从 1 开始——包括「旧记录已过 `forgetAt`、尚未清扫、这次 Init 的继承次数为 0」的情况（成功后表中同样不留该 key 的记录）；准入的时间采样在表锁内（注入的时钟断言自己被调用时表锁已被持有）：`forgetAt` 之前取到表锁的准入一定继承，清扫先取到锁并删除之后的准入采样到的时间不早于 `forgetAt`；退避结束后超过 `InitFailureWindow` 无请求 → 下一次失败为 1，且与物理清扫是否发生无关（停住清扫，`forgetAt` 已过但记录仍在表中 → 仍为 1）；Init 在窗口内被准入、窗口外才失败 → 延续为 `n + 1`；「被准入」按 `admit` 提交时刻判定（在窗口末尾前提交、goroutine 推迟到窗口后才进入 Init → 仍延续）；带着记录的 Init 运行期间记录被清扫掉 → 失败后以 `n + 1` 重新写入；Kick / Kill 一个退避中的 key → 下一次 Dispatch 立即重新 Init，再失败为 `n + 1`；对已到期的记录再次 Kick → `until` 不被推后；迁移扫描删除 `!isMe` 的记录、保留 `isMe` 的；路由类错误（`ErrWrongFlag` 等）不调用策略、不写表；策略 panic → 按 0 处理并记日志；策略为 nil 时不写表；清扫：`forgetAt` 之后记录被删除、`failure_records` gauge 归零，表为空时不取表锁（白盒）；重建：写入大量记录后让其中大部分过期，清扫后表被换成一张新 map（白盒：底层 map 已更换、高水位被重置），剩余记录的次数、到期时间、错误保持不变，重建期间并发的准入与写入不丢记录；删空即释放：大量记录被 Init 成功 / 迁移 / 撤销逐条删到零（期间不触发清扫）→ 旧 map 被丢弃、高水位归零（白盒），之后表为空、清扫不取表锁，再写入一条记录正常工作 |
| INV-13 窃取后静默 | P4b 回归（无同步关系的 goroutine 调 Kill）在 `-race` 下无报告；被窃取的 worker 醒来后不再调用 `fakeMO` 的任何方法；任务包装内的框架前置 / 尾声写入见 §9。区分两类测试：符合「冻结直到 Kill 结束」前提的用例断言无竞争；回调与 Kill 任意竞争的用例只断言 worker / manager 状态与 Destroy 次数正确，不对业务状态做无竞争断言 |
| INV-14 tick | worker 忙时 Tick 100 次 → 只执行一次、拿到最新轮次；tick 先于排队的业务任务执行；init 与 halting 中不置位、不执行；业务任务已满时 tick 照常执行（不丢）；Tick 每次耗时超过 tick 周期 → 两次 tick 之间队列条目照常推进，续锁任务不被饿死 |
| INV-15 迁移后置条件 | `CheckAndKickObjects` 返回时，所有 `!isMe` 的对象已登记关闭（白盒）或最终被 Destroy（黑盒）；`isMe` 的对象不受影响；失败表中当时已有的 `!isMe` 记录被删除；跨过环更新的 Init 随后失败 → 它写入的记录在自己封口时被撤销，之后的准入看不到 |
| INV-16 无竞争 | P5 回归改为走真实路径：stateless dispatcher + worker3 + `ObjectDispatcherUnaryInterceptor`，循环调用一个 bypass 方法的同时 `Destroy`，`-race` 无报告。`TryExecute(WrapTaskWithHaltingCheck(...))` 不再是合法用法（它只适用于排队任务），不作为回归用例 |
| INV-17 单向通信 | 白盒：manager 的 inbox 只接收 `migrate` / `stop`（类型层面保证）；manager 退出后启动的对象收尾、Kill、Kick 全部正常（见 INV-11、INV-7） |
| INV-18 卡死探测 | worker 卡在业务任务中，两次 `probeShard` 的时间相差 ≥ `StuckThreshold` → `stuck_total` 加一；再探测不再加（同一步骤只计一次）。**接口分类**：卡在 RPC handler 中 → `kind="rpc"`，日志带方法全名；cast → `cast`；stream 的 Connect / Handle / Disconnect → `stream`，日志带 `connect` / `handle` 与 api 号 / `disconnect`；续锁 → `refresh`；Tick → `tick`；业务直接 `Dispatch` 的闭包 → `task`；没有标签的 `IterateShard` 条目 → `maintenance`；日志同时带 key 与持续时长。上一个任务的标签不会被带到下一个任务（RPC 结束后执行一个无标签任务并卡住 → `task`，不是上一个 RPC 的方法名）；两次探测紧挨着（积压的分片事件被连续处理，时间差小于阈值）→ 不计，之后时间到了才计；观察时刻在 worker 的锁内采样（注入的时钟：分片事件的时间为 t0，回调在 t0 之后才开始并被观察到，下一次探测在 t0 + 阈值 → 不计，因为从观察时刻算还不足阈值）；Init / BeginDestroy / 在途 bypass / Destroy 各自阻塞 → 分别以 `kind` = `init` / `begin_destroy` / `bypass_wait` / `destroy` 计数；两次探测之间执行了多个短任务（`execSeq` 变化）→ 不计；空闲停泊、halting 等待、等名额跨多次探测 → 不计；`TickDuration = 0` 时照常工作；高频公开 `Tick` 不影响结果；`StuckThreshold < 0` 时不启动探测；被窃取的 worker（`exec == stolen`）不被探测；停机扫描之后不再探测，由 `WaitStop` 的清单覆盖（§10） |

## 5. 投递 × 状态矩阵

对 `Dispatch`、`TryDispatch`、`IterateShard` 的 dispatch、`TryExecute` 四个入口，逐一放到以下状态中，断言返回值与任务是否被调用（design.md §5 表格逐格对应）：

`init`（Init 阻塞）、`running`、`halting`（done 未关闭）、`sealing`（排空中，用阻塞任务停住）、`bypass-wait`、`await-permit`（名额被占满）、
`destroying`（Destroy 阻塞）、已摘除、被窃取、Init 失败（封口到摘除之间，用门闩停住）、退避期内、退避已到期、key 不存在、manager 已 Stop。

重点格子：halting 中 `Dispatch` 返回 `ErrHalting` 且**不入队**，`TryDispatch` 与 `IterateShard` 入队并执行；halting 之前已入队的任务在 halting 中照常被调用（err == nil）。

另测：业务任务已满 → `Dispatch` / `TryDispatch` 返回 `ErrObjectBusy`，而 `IterateShard` 照常入队并执行（不计入 `QueueSize`）；满时的快速失败不取 mailbox 锁（白盒）；
队列恰好满时进入 halting → `Dispatch` 得到 `ErrHalting` 而不是 `ErrObjectBusy`；队列恰好满时封口 → `Dispatch` 得到 `ErrHalting`、`TryDispatch` 得到 `ErrObjectNotExist`；
`IterateShard` 与业务任务交替投递时执行顺序与投递顺序一致；`Dispatch(nil)` 返回错误；
key：`("a", "b:c")` 可以创建，`Kick("a:b:c")` 与 `Dispatcher.Destroy("a", "b:c")` 都关闭它；`("a:b", "c")` 在新建时得到 `InvalidArgument`（C18），所以两者不可能同时存在、管理入口的字符串没有歧义；结构体 key 不含 RouteKey，`Dispatcher.Kill` / `Destroy` 构造的不带 RouteKey 的 key 能找到对象。

## 6. 生命周期用例

1. **Init**：成功后 bypass 打开；失败时排队任务拿到真实错误（不是 `ErrObjectMoved`，P6 回归）、封口到摘除之间的 Dispatch 拿到同一错误；
   工厂 panic / Init panic → `ErrServerPanic` 且排队任务被完成；Init 期间到达的 close 先于任何业务任务被处理，且 bypass 不打开。
2. **running**：标志按 kill > close > tick 的顺序先于队列条目处理；业务流量持续时 close 仍在下一项之前生效；回调中 `RequestClose` → 下一项之前进入关闭；
   回调期间同时到达外部 close → 以外部原因 Destroy。
3. **halting**：bypass 关闭、`Dispatch` 入口关闭；BeginDestroy panic / 返回 nil 视为完成；tick 丢弃；期限到达时即使队列非空也进入 sealing。
4. **sealing**：已接收任务全部执行；新 Dispatch 得到 `ErrHalting`，新 TryDispatch 得到 `ErrObjectNotExist`。
5. **bypass-wait**：bypass 内同步 `Process` 同一对象立即得到错误、不死锁；长时间不返回由探测报告（INV-18）。
   入口的原子检查：sealing 排空后、进入 bypass-wait 之前（门闩停在两者之间，此时 `exec == idle`）Kill 登记标志 → 放行后 worker 在入口看到 kill，不进入 `Wait`，
   直接 Destroy(ForceKill)，即使 bypass 永不返回。
6. **await-permit**：封口后 `IterateShard` 返回 `ErrObjectNotExist`、不执行；期间 kill → 放弃等待直接 Destroy(ForceKill)（见 INV-7）。
7. **destroying / done**：Destroy 返回 error / panic → 只记日志，对象照常摘除、令牌照常取回、`objects` gauge 减一；整个收尾不向 manager 发送消息。

## 7. 主动退出

| 用例 | 层 |
|------|----|
| `CloseRequested()` 返回 true 后，下一项业务任务在 halting 中执行（被包装的 RPC 得到 `ErrHalting`），Destroy 的 reason 为 `Requested` | 单元 |
| 业务 handler 返回 `(nil, CloseObject(err))`：客户端收到的就是 err 本身（code / message / details 不变）；对象随后被 Destroy(Requested) | 组件（middleware） |
| 业务 handler 返回 `(resp, CloseObject(nil))`：客户端收到成功响应 resp；对象随后被关闭 | 组件 |
| cast 方法返回关闭标记 → 对象被关闭 | 组件 |
| bypass 方法返回关闭标记 → 准入这次 bypass 的 worker 被置 close 标志并关闭，无数据竞争；bypass 在 `RequestClose` 之后 panic → 关闭标志仍被转发 | 组件 |
| 用户 Tick 返回 `CloseObject(nil)` → 关闭；返回普通错误 → 只记日志 | 组件（dispatcher） |
| InitObject 返回 `CloseObject(...)` → `ManagedObject.Init` 还原后按 Init 失败处理（结果为 OK 时为 `FailedPrecondition`），策略看到的是还原后的错误 | 组件 |
| 非委托方法、没有 routeKey 的直接调用返回 `(resp, CloseObject(nil))` → 客户端收到成功响应（所有返回路径还原结果），没有对象被关闭 | 组件 |
| handler 与 hive 拦截器之间的拦截器用 `%w` 包装标记 → 仍被识别，客户端看到的是标记里的 `result`；重新构造错误（`status.Error(code, err.Error())`）→ 标记丢失、关闭不发生（文档写明的限制，用例固定这一行为） | 组件 |
| 下游服务的 handler 返回关闭标记 → 经过网络后本服务拿到的只是普通结果，本服务的对象不受影响（无级联） | 集成 |
| cast 在 halting 中到达 → 调用方得到 `ErrHalting` 而不是 `ErrCast`（没有「已应答却被丢弃」）；halting 之前已入队的 cast 行为不变 | 组件 |

## 8. 跨包用例

- **core**：`CloseObject` / `DecodeCloseObject` 的往返：`result` 为 nil、普通 error、status error（含 details）时还原出的是同一个值；被 `%w` 包装后仍被识别；
  `CloseObject(CloseObject(x))` 不叠加；非标记错误原样返回 `(err, false)`。
  未还原时的降级表现单独测：`result` 为 status 错误时，`errors.Is`、`status.Code`、`status.Convert(mark).Message()`、`core.IsRetryableError` 与直接对 `result` 调用的结果一致
  （经真实 gRPC 服务端返回给客户端的 code / message / details 也一致）；`CloseObject(nil)` 是非 nil 错误，`status.Code` 为 `Unknown`、`IsRetryableError` 为 false；`result` 为 `context.Canceled` / `context.DeadlineExceeded` 时，经真实 gRPC 服务端返回的 code 与直接返回该错误时相同（`Canceled` / `DeadlineExceeded`）。
- **dispatcher**：`ManagedObject.mu` 只保护元数据：自定义 `ss.Close` 在 `Destroy` 中回调 `UnregisterStream`、`RegisterStream` 在 `destroyed` 后关闭 stream 时再回调 `UnregisterStream` → 不死锁。
  Connect 先确认、后登记（C15）：业务没有调用 `ConfirmConnected` → 任务返回前 CONNECTED 已发出，之后才登记；业务已调用 → 不重复发送；任务执行时连接已经结束（`Process` 因客户端断开提前返回后任务才运行）→ 不登记；连接建立后立即关闭对象 → 客户端先收到 CONNECTED、后收到 HALTING。
  `BeginDestroy` 立即返回（C9）：`Halting()` panic → 被后台发送自己 recover，进程不退出、`done` 照常关闭；真实 gRPC 流控场景（客户端不读、业务推送把发送窗口耗尽）→ HALTING 阻塞，期限到达后 `Destroy` 关闭 stream，RPC 结束、后台 goroutine **最终**退出（用 `Eventually` 断言，不断言 Destroy 返回时已经退出——Disconnect 可能再等约 5s；不能只用「Close 主动放行」的替身证明）；某条 stream 的 `Halting()` 阻塞（门闩）→ `BeginDestroy` 照常返回，其余 stream 的 HALTING 不被它推迟，`done` 在 ctx 到期时关闭、记 `halting_timeout`；ctx 被取消（Kill）时 `done` 同样关闭但不记 `halting_timeout`；其余 stream 的 `RecvDone` 全部就绪而那条发送仍阻塞 → `done` 仍只在 ctx 到期时关闭（它的 `RecvDone` 未到）；`Destroy` 关闭 stream 后发送返回，后台 goroutine 退出（无泄漏）；没有 stream 时 `done` 立即关闭。
  streamToken 绑定对象身份（C10）：对象销毁并重建后，旧连接迟到的 Handle / Disconnect 在新实例上被丢弃，旧 handler 不被调用。
  活动标签：登记 / 清除 / 读取可从不同 goroutine 并发调用（`-race`）；任务 panic 后标签被清除；`Destroy` 之后登记与读取无害；任务以 `err != nil` 被调用（对象为 nil）时不登记、不解引用对象。
  `Tick` 识别关闭标记；`Object()` 在 `Destroy` 之后仍返回同一个对象（Kill 时在途的 bypass 会读它）；`RequestClose` 先到先得、可从多个 goroutine 并发调用（`-race`），`Destroy` 之后调用无害；`Destroy` 三步独立保护（`ss.Close` panic 后锁仍释放）、用户 Destroy 的 error 被记录；
  `Occupy` 对 `(nil, nil)` 返回错误并回滚锁；`ObjectInit == nil` 时 `NewDispatcher` 报错；`Dispatcher.Destroy` 的关闭原因为 `Requested`。
- **middleware/server**：所有返回路径还原结果（委托、非委托、无 routeKey、bypass、cast、Dispatch 失败），非委托路径不执行关闭；RPC 与 cast 任务执行期间 `Activity()` 返回对应的种类与方法全名，结束后为空；`tryBypass` 不再读 halting，
  P5 场景在 `-race` 下无报告。

## 9. Kill 用例

| 场景 | 期望 |
|------|------|
| worker 阻塞在业务任务中 | Kill 返回时已 Destroy(ForceKill)、已摘除；排队任务以 `ErrObjectMoved` 完成；放行后 worker 无任何新调用 |
| worker 阻塞在 tick / `IterateShard` 任务中 | 同上 |
| 窃取时有在途 bypass（bypass 永不返回） | Kill 不等待：返回时已 Destroy(ForceKill)、已摘除；之后放行 bypass → 无 panic，`-race` 无报告（bypass 只读 `w.mo` / `Object()`、写关闭请求），它迟到的关闭请求不影响同 key 的新实例 |
| worker 停在 bypass-wait（bypass 永不返回）时 Kill | 窃取：Kill 返回时已 Destroy(ForceKill)、已摘除，不占名额；之后放行 bypass → worker 从 `Wait` 返回后看到 `stolen`，静默退出，Destroy 仍恰好一次 |
| bypass-wait 中 bypass 恰好返回与 Kill 竞争（循环 1000 次） | 三种结果之一：Kill 先窃取；worker 先回到循环、Kill 登记标志，worker 在等名额时以 ForceKill 销毁；worker 已经拿到名额并提交 `destroying`，Kill 无操作，按原来的原因正常 Destroy。任何一种都是 Destroy 恰好一次 |
| worker 空闲、有在途 bypass（永不返回）时 Kill | worker 收到 kill 标志后不等 bypass，直接 Destroy(ForceKill) 并摘除 |
| worker 空闲 | Kill 返回后最终 Destroy(ForceKill)，不经 halting、不占名额 |
| worker 在 Init 中 | Init 成功后立即 Destroy(ForceKill)，业务任务不执行；Init 失败则不 Destroy |
| worker 在 BeginDestroy 中（`fakeMO` 的门闩；dispatcher 的实现不会阻塞在这里） | 不窃取；BeginDestroy 返回后立即走 kill 路径 |
| worker 在 Destroy 中 | Kill 立即返回，Destroy 仍恰好一次 |
| key 没有 worker、失败表中有记录 | 退避结束，连续次数保留；下一次 Dispatch 重新 Init |
| Kill 与 worker 自然醒来竞争（循环 1000 次，回调在 Kill 前后随机返回） | Destroy 恰好一次，收据审计通过，`-race` 无报告 |
| 两个 Kill 并发 | Destroy 恰好一次 |
| worker 在 await-permit 中（名额被占满）时 Kill | 不窃取（没有在执行回调）；登记 kill；worker 离开等待、Destroy(ForceKill)，不占名额；`destroy_waiting` gauge 正确 |
| Disconnect 任务先 `UnregisterStream` 再在业务 Disconnect 中阻塞，未同步的 goroutine 调 Kill | `-race` 无报告 |
| Connect 任务阻塞在 OnConnect，Kill 完成后放行 OnConnect（违反冻结前提的「之后醒来」场景） | `RegisterStream` 看到 `destroyed`，关闭该 stream 而不登记；`-race` 无报告 |
| bypass 返回关闭标记时对象已被 Kill 并在同 key 上重建 | 关闭请求只落在旧实例上（被丢弃），新实例不受影响 |
| P4b 场景（未同步的 goroutine 调 Kill） | `-race` 无报告 |

## 10. Destroy 并发与停机

- 名额：峰值、长尾不阻塞、`destroying` / `destroy_waiting` gauge 数值正确；阻塞的 Destroy 由探测计入 `stuck_total{kind="destroy"}`。
- Stop / WaitStop：`Stop` 在所有对象登记关闭后返回（Destroy 门闩关闭时也能返回），之后 `Dispatch` 返回 `ErrClosing`；`WaitStop` 在全部 Destroy 后返回；
  有一个 Destroy 永久阻塞时 `WaitStop` 在 `StopStallTimeout` 后返回，日志给出剩余数量并列出该对象的 key 与 `kind`（`destroy`；卡在 BeginDestroy / 在途 bypass 时相应为 `begin_destroy` / `bypass_wait`；卡在某个 RPC 中时为 `rpc` 与方法名），清单条数有上限；`StopWaitMax` 生效；两者幂等、可并发调用；
  经 stateless dispatcher 的 `Close()` 有界返回。
- `WaitStop` 返回之后：`DestroyConcurrency=1`，A 的 Destroy 阻塞导致 `WaitStop` 停滞返回；随后 C 完成 halting——C 仍要等名额，
  普通 Destroy 并发始终 ≤ 1；放行 A 后 C 拿到名额；manager 早已退出也不受影响。
- 没有任何对象时 Stop：扫描完成即回复，`WaitStop` 立即返回。
- 停机扫描尚未完成时 `WaitStop` 的停滞计时不开始；所有对象最终都收到关闭。
- `CheckAndKickObjects`：返回时不等待 Destroy（Destroy 门闩关闭时也能返回）；manager 退出后调用 → 发送或等待回复阶段经 `done` 立即返回。

## 11. manager 循环其他用例

- Kick：活跃对象关闭；退避中的 key 结束退避、下一次 Dispatch 立即重新 Init（连续次数保留）；不存在的 key 无副作用；
  manager 被一次长扫描占住时 Kick 仍立即返回且关闭不丢（Kick 不经过 manager）。
- 自我补充的 `IterateShard` 任务：一个任务在回调中再次 `IterateShard` 投递自己——它与业务任务按 FIFO 交替，业务持续推进；close 标志仍在下一项之前生效；sealing 之后投递失败，排空有限并进入 Destroy。
- tick 调度：`TickDuration` 开启后每个 running 对象在一轮内被置 tick 标志，轮次单调递增（shard 0 时加一）；init 与关闭中的对象不被置位、不被唤醒。
- 淘汰（`evictOnce`）：访问位——新建对象第一轮不会因空闲时间被淘汰（数量超限时仍可能被选中）；两轮扫描之间有业务任务 → `idleSince` 刷新；一个跨了多轮扫描的长业务任务返回时再次置位，结束后的第一轮扫描把它算作刚刚活跃（不会一结束就被淘汰）；扫描恰好碰上对象在执行 tick 或维护任务 → 这一轮跳过它但不刷新 `idleSince`，只有 tick 没有业务请求的对象照常在 `EvictMaxIdleTime` 之后被淘汰；连续空闲超过 `EvictMaxIdleTime` → 置 `close(IdleKick)`；
  数量淘汰选 `idleSince` 最早的；复查：选中之后、置位之前到达业务任务 → 放弃；队列中只有 `IterateShard` 任务 → 仍淘汰；卡在业务任务中的 worker（`exec == stealable`）不被淘汰；
  tick、`IterateShard` 任务不置访问位；**bypass 计为活跃**：只有 bypass 流量的对象不被空闲淘汰（每轮扫描之间有一次成功的 `TryExecute`），一个跨了多轮扫描、但持续时间不到 `EvictMaxIdleTime` 的 bypass 返回后，对象从返回时刻起重新计空闲（返回后的第一轮不被淘汰）；持续时间超过 `EvictMaxIdleTime` 的在途 bypass 不阻止淘汰：对象被置 `close(IdleKick)`，但 Destroy 在这次 bypass 返回之后才发生（已知限制）；准入失败的 `TryExecute`（init 中、halting 中）不置位；访问位的读写与扫描并发无 `-race` 报告；已有 close / kill 标志的不重复处理；单轮不超过 `EvictBatch`；`evict_objects_total` 等于实际置位数。
- 一个事件处理到底：迁移扫描进行中到达的 tick 分片、探测分片在扫描结束后依次处理，彼此不并发（`testHookManagerEvent` 记录的事件序列）；不断言「不丢」——`ShardedTicker` 的缓冲满了会丢事件，设计只要求丢事件不造成错误（tick 少一轮、探测更晚）。

## 12. 压力测试

随机混合以下操作，持续 2–5s，多个 key（少量热点 + 大量冷 key），`-race -count=10 -cpu 1,4,8`：

`Dispatch` / `TryDispatch` / `TryExecute` / `IterateShard` / `Tick` / `Kick` / `Kill` / `CheckAndKickObjects`（随机 isMe）/ 随机 Init 失败（策略随机返回 0 或短 TTL）/
淘汰与探测以很短的周期运行 / 最后 `Stop`。

审计：收据账本「恰好一次」；`fakeMO` 重叠检测；每个 Init 成功的对象 Destroy 恰好一次；同一 key 任意时刻至多一个 Init；退避期内（未被 Kick / 迁移清除时）Init 次数为 0；
Stop 后 `Count() == 0`、map 为空、goroutine 数回落。

## 13. 集成测试（tests/integration）

1. 把 `setup_test.go` 的 worker 构造切换为 worker3（以配置开关或构建标签保留 v1 选项），现有 27 个用例全部通过。
2. 新增：RPC 返回关闭标记后对象被重建（客户端看到的是标记里的结果）；Tick 返回关闭标记；配置指数退避策略后 InitObject 持续失败：退避期内不访问后端、退避时长随连续次数增长、恢复后计数归零；Kill 卡住的对象后新请求恢复；
   迁移期间 dispatcher 事件循环不被阻塞（迁移进行中续锁仍按时派发）；迁移中带 stream 的对象：halting 期间持续的 RPC 不影响尾部 stream 消息被处理。

## 14. 基准与资源

| 指标 | 方法 | 目标 |
|------|------|------|
| 每对象常驻内存 | 2 万空闲对象，`runtime.ReadMemStats` 差值（堆与栈分开） | 堆 ≤ 1 KiB / 对象（P8 原型约 320 B；v1 约 10 KiB） |
| 空闲唤醒（发一个、等结果） | 同一对象 | 与 v1 持平（P8：1 核约 250 ns，8 核约 420 ns） |
| 热点对象闭环（P = 1 / 8 / 64 / 512 个调用方各自等回复） | 同一对象 | 与 v1 差距 ≤ 15% |
| 热点对象过载（队列满后紧密重试） | 同一对象，8 / 64 个生产者 | 不劣于 v1 的 2 倍；满时快速失败不取锁 |
| 多对象随机投递 | 1 万个对象 | 不劣于 v1；`Dispatch` 路径 0 次分配（结构体 key） |
| 活动标签的开销 | middleware 的 RPC 任务，登记 + 清除 | 0 次分配，相对不登记时无可测差异 |
| 失败表非空时的 Dispatch | 表中有 1 万条记录，对已有对象投递 | 与表为空时相同（热路径不访问失败表） |
| 开启淘汰后的 Dispatch | 同上，`EvictDuration > 0` | 与关闭淘汰时无可测差异（访问位，不读时钟） |
| Stop 2 万对象 | Destroy 空操作 | 不慢于 worker2（用移除前保存的基线） |
| 迁移 / 淘汰 / 探测扫描 | 10 万、100 万对象的单次扫描耗时 | 记录；预期百万对象 0.1–0.2s |

## 15. 验收

- `p=standards/worker3 make lint` 0 issue；`p=standards/worker3 make test` 通过；改动涉及的 `core`、`dispatcher`、`middleware/server`、`standards/worker` 同样通过 lint 与 test；移除 `standards/worker2` 之后全仓库的 lint 与 test 通过，且不再有对它的引用。
- `go test -race -count=10 -cpu 1,4,8 ./standards/worker3/...` 稳定通过。
- 覆盖率 ≥ 90%。
- `tests/integration` 切换到 worker3 后全部通过。
- 变异检查：逐个回退「halting 逐项检查期限」「halting 关闭 `Dispatch` 入口」「Kill 不等在途 bypass」「`BeginDestroy` 不同步发送 HALTING」「窃取后静默退出」「封口后排空」「准入屏障复查」「准入在桶写锁内查失败表」「失败记录先于摘除写入」「Destroy 后摘除」「`IterateShard` 不计入 `QueueSize`」「关闭中不接受 close / tick 唤醒」，对应用例必须失败。
- 性能验收在 Linux 目标机上运行 §14 的基准（P8 的数据来自 darwin/arm64，只作参考）。
- 以下交错必须用门闩或挂钩构造成确定性用例，随机压力测试不能替代：陈旧唤醒、kill 与令牌同时就绪、`admit` 已过 `closed` 检查未加 `live`、Tick 持续超时、满队列时进入 halting / 封口、失败记录写入与摘除之间的 Dispatch 与 Kick、跨过环更新的 Init、进入 bypass-wait 之前登记的 Kill、错误分支阻塞的排队任务与 Kill / Init 失败。
