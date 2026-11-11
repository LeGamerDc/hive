# worker3 两份设计的对比

> 工作缓存文件。`design.md`（Claude）与 `design-codex.md`（codex，gpt-6-astra，reasoning max）在互不可见的情况下独立完成：
> codex 被要求不得读取 `standards/worker3/docs/` 下的其他文件，Claude 在 codex 完成前没有读取它的输出。
> 本文对比两者，并记录合并进 `design.md` 的结论。
>
> 后续变化（2026-11-06）：用户决定 Init 退避策略由业务提供（按连续失败次数返回时长），两份设计中的 `INIT_BACKOFF` 标记 / 信封都已废弃，
> 见 design.md §8；本文中关于退避标记的对比只作历史记录。

---

## 1. 结论

1. **需求理解与核心机制高度一致**（§2）。两份设计独立得出了同样的骨架：tick 进入标准 FIFO 且至多一个；关闭意图持久、合并、不可丢；
   halting 逐项检查截止点；封口后排空有限集合；Destroy 返回后才按身份摘除；manager 持有 Destroy 名额与 FIFO；
   退避用 `ErrorInfo` 标记与不占 goroutine 的负缓存；迁移扫描不等待销毁；ScopedWaitGroup 当前版本正确。
2. **最大的分歧是「热路径是否经过 manager」**。codex 让所有 Dispatch / TryExecute 都经过 manager 准入并等待回复，
   任务结果也回到 manager——模型最纯（worker3 内没有锁），代价是全节点的 RPC 吞吐与延迟受一个 goroutine 约束，且需要
   `Task → Future`、`provider`、`stream` 的全面 breaking。Claude 只把**管理面**串行化，热路径保持并行（每 worker 一把 mailbox 锁）。
   用户列出的串行范围是「tick / destroy / refresh / evict / hashring update」，不含 RPC 准入；根 README §1.2 又把「最小化框架开销」
   列为设计目标。**保留 Claude 的骨架。**
3. **codex 有 6 处做得更好，已合并进 design.md**（§4）：可表达「成功并关闭」的错误信封、bypass 不再读 halting、Kill 等待在途 bypass、
   Stop / WaitStop 拆分、扫描分块、指令的校验规则；另有 6 条新发现已核对并写入 findings（C14–C19）。
4. codex 把 stream 层问题（背压、HALTING 异步发送、CONNECTED 先于 HALTING、EOF 后回复、旧 token 的代次）和显式续锁 / 锁丢失纳入了本轮。
   这些问题属实，但与 worker manager 的架构正交，建议作为**阶段二**（§5）。

---

## 2. 共识（两份设计独立得出）

| 主题 | 共同结论 |
|------|----------|
| tick | 进入标准 FIFO，与业务任务保持顺序；每对象至多一个未执行的 tick；队列满时丢弃并计数；关闭中不执行 |
| 关闭意图 | 持久状态而非可丢消息；重复请求合并；先到的原因生效；Init 期间到达的关闭在 Init 返回后、任何业务之前生效 |
| halting | 截止点在每一项之间检查，持续流量不能推迟它；之后封口，只排空有限的已接收集合 |
| 摘除 | Destroy 返回之后才摘除；按身份；关闭中同 key 请求得到可重试错误，不在本节点重建 |
| Destroy 并发 | manager 内的计数与 FIFO；只限 Destroy 阶段；长尾只占自己的名额；不设租约超时；慢 Destroy 只告警 |
| Init 失败 | 同一批已接收任务拿到同一个真实错误，不再出现可重试的 `ErrObjectMoved` |
| 退避 | `errdetails.ErrorInfo` 标记，TTL 上限 10m、数量预算 10000；负缓存记录不占 goroutine；到期后由下一次请求单飞重建；路由类错误永不缓存 |
| Kill | 框架状态无竞争可以做到；被杀回调卡住之前写的业务内存与 `Destroy(ForceKill)` 之间的竞争无法由框架消除，必须写进契约；卡在 Init / BeginDestroy / Destroy 中的对象无法 Kill |
| bypass | 进入关闭即停止准入；Destroy 前等在途 bypass 归零；先封口再等待，避免 bypass 内同步调用同一对象形成等待环 |
| ScopedWaitGroup | 当前版本（`c088e11` 之后）没有用户怀疑的 bug；问题出在旧 worker 的使用范围 |
| 迁移 | `CheckAndKickObjects` 不等待 Destroy，dispatcher 事件循环不再被迁移阻塞 |
| 停机 | 准入屏障在创建路径中复查 |
| Destroy 错误 | 只记日志不重试是有意设计；`ManagedObject.Destroy` 的三步各自保护；修正 `ObjectI.Destroy` 的「可能重试」注释 |
| 接口 | `ObjectI.Tick` 返回 error（breaking） |
| 复用 | `internal/fifo`；不再使用 `internal/evictor`（它仍被 streammgr 使用，不动它） |

---

## 3. 分歧

| 维度 | Claude（design.md） | codex（design-codex.md） | 评估 | 结论 |
|------|---------------------|--------------------------|------|------|
| 热路径 | 并发 map + 每 worker mailbox 锁，Dispatch 不经过 manager | 所有准入经 manager 并等待回复；任务分配与完成也经 manager（每任务 ≥ 2 个 manager 事件 + 回复） | codex 自己把「单 manager 是 CPU / 延迟汇聚点、尚无实测」列为首要风险；一次长扫描或一波关闭会直接加到所有 RPC 的延迟上 | 保留 Claude |
| Task 契约 | 不变（闭包 + err），恰好一次靠「封口后排空」 | `Task{Run} → Future`；`Dispatch` 返回 Future；`DispatchTo(ref)`；`Kill(ref, opID)` | Future 让 manager 能在 Kill 时完成在途请求、统一解码结果；但要改 core / provider / dispatcher / middleware / stream 全部调用方 | 不采纳；在途请求被 Kill 时由调用方超时，结果解码放在 middleware |
| 主动退出编码 | 保留原 code、追加标记；只能伴随错误 | 固定外层 `Aborted` + `ErrorInfo{resultCode, version}`；`ExitWorker(nil)` 表达「成功并退出」 | codex 解决了 Claude 的 Q1 限制；解码在 middleware 同样可行 | **采纳** |
| halting 竞争 | `ManagedObject.halting` 改原子量 | bypass 不再读 halting，是否准入只由准入决定 | codex 不需要任何跨 goroutine 读取 ManagedObject 内部字段 | **采纳**：`tryBypass` 去掉 `WrapTaskWithHaltingCheck`，halting 保持普通字段 |
| Kill 与在途 bypass | 不等（v1 语义）；bypass-wait 可被窃取 | 等在途 bypass 自然归零 | 不等会让 bypass 读者与 `Destroy` 并发——正是用户要消除的竞争；代价是永不返回的 bypass 让对象无法被 Kill（与卡住的 Destroy 同类） | **采纳**（Q14） |
| Kill 是否占名额 | 不占（紧急路径） | 占（硬上限无例外） | 卡住的 Destroy 占满名额时，Kill 会排在它们后面 | 保留 Claude（Q15） |
| Kill 适用范围 | 任意对象：卡在用户代码中则窃取，否则投递信号由 worker 自行销毁 | 只接管已开始的业务操作（需 operation ID），空闲对象应改用 Kick | Claude 保持 `Kill(key)` 现有语义 | 保留 Claude |
| Stop 语义 | Stop 阻塞到完成 / 停滞 | Stop 建立屏障、发出关闭后即返回；WaitStopped(ctx) 等完成 | codex 与 `provider/worker.go` 的现有注释（「Stop 开始关闭流程」「WaitStop 等待所有对象关闭完成」）一致；v1 两者都不符 | **采纳**；`WaitStop` 仍以停滞超时为界，保持 `Dispatcher.Close` 有界 |
| 扫描 | 一次扫完全部桶 | 分块推进，每类事件有处理预算 | 百万对象时一次扫描约数十毫秒，期间名额发放等被推迟 | **采纳**：每轮循环扫一个桶，与其他事件交替 |
| 指令校验 | 未定义 | 畸形 / 冲突 / 未知版本的标记不执行并记 `directive_invalid`；`INIT_BACKOFF` 只在 Init 结果中生效；Init 返回关闭标记按失败处理 | 健壮性规则，成本低 | **采纳** |
| 续锁 | dispatcher 调度，经 `IterateShard` 投进控制通道 | manager 调度显式 `ManagedObjectI.Refresh() error`，结果三态，`pass=false` → `OwnershipLost` 关闭 | codex 更完整，但把锁周期引入 worker manager 并改接口；锁丢失处理用户本轮未要求 | 阶段二（与锁丢失一起） |
| 控制面故障判定 | 控制任务队列（容量 4）满即故障 | 控制意图的等待时长指标，且明确「不能据此断言故障」 | 等待时长会把合法的慢回调也算进去，正是用户想避免的「偶然繁忙」误判 | 保留 Claude；等待时长可作为附加观测 |
| 负缓存预算满 | 退化为普通失败（不缓存） | 预留制：正在 Init 的 key 也占预算，满则拒绝新 key 创建 | Claude 偏可用性，codex 严格兑现 TTL 但可能挡住健康 key | 保留 Claude（Q16） |
| Kick 与负缓存 | Kick 删除负缓存（运维手动清除） | 不删除 | — | 保留 Claude（Q17） |
| 旧 stream token（C10） | dispatcher 内身份校验（可选） | generation + `DispatchTo(ref)` | 都能解决；Claude 的改动更小 | 保留 Claude（Q12） |
| stream 背压 / HALTING / CONNECTED / EOF | 列为已知限制 | 完整的 stream 改造 | 问题属实（C8、C9、C15、C16） | 阶段二（Q18） |
| 指标 | 沿用 `hive_worker_*`，惰性注册复用 | 新的 `hive_worker3_*` + 注入 Registerer | 替换 v1 后看板连续更重要 | 保留 Claude |
| 配置错误 | nil factory panic，其余归一化 | `New` 返回 error，非法值报错（creator 签名 breaking） | — | 保留 Claude |
| registry key | `WorkerKey` 字符串 | `(ns, objectKey)` 结构体 | `:` 拼接确有歧义（C18） | 采纳约束：ns 不得含 `:`，接口不变 |
| tick 合并 | 更新已排队 tick 的轮次；nowMilli 取执行时刻 | 保留首个 tick 的轮次；nowMilli 取调度时刻 | 细节 | 保留 Claude（Q9） |

---

## 4. 合并进 design.md 的改动

| # | 改动 | design.md 位置 |
|---|------|----------------|
| M1 | 主动退出改用 codex 的信封编码：外层固定 `codes.Aborted`，`ErrorInfo` 带 `resultCode` 与 `version`；`CloseObject(nil)` 表示「成功并关闭」，middleware 解包后返回原响应 | §7 |
| M2 | bypass 路径不再调用 `WrapTaskWithHaltingCheck`；`ManagedObject.halting` 保持普通字段 | §3.3、§11、§13 |
| M3 | kill 路径（信号与窃取）在 Destroy 前等待在途 bypass；bypass-wait 不再可被窃取 | §6、§10 |
| M4 | Stop 只建立屏障并发出关闭；WaitStop 按进度等待、以停滞超时为界 | §12.3、§13 |
| M5 | 迁移、停机、淘汰扫描按桶分块，与其他事件交替 | §12.1 |
| M6 | 指令的校验规则 | §7、§8 |
| M7 | findings C14–C19 | findings.md |

---

## 5. 阶段二候选（不在本轮）

> 2026-11-10 起，这些问题连同相关性判断统一记录在 [open-issues.md](open-issues.md)；其中 HALTING 同步发送（C9）已提前纳入本轮。下表保留作历史记录。

| 项 | 来源 | 内容 |
|----|------|------|
| stream 入站背压 | codex §10.1 | 队列满时 Handle 等待空位而不是丢消息（C8），需要 `StreamHandler.Handle` 返回 error |
| HALTING 异步发送 | codex §10.3、review-1103 M2 | `BeginHalting(ctx)` 不在 worker 内阻塞；期限联动 transport abort（C9） |
| CONNECTED 先于 HALTING | codex §10.3 | Connect 完成前排好确认顺序（C15） |
| EOF 后的回复 | codex §10.2 | 接收结束与业务排空分离，尾部消息的回复能送达（C16） |
| 显式续锁与锁丢失 | codex §11.3、review-1103 P4 | `Refresh() error` 三态结果，明确丢锁 → 以 `OwnershipLost` 关闭；worker3 的 `CloseRequested` 已为它预留落点 |

---

## 6. codex 交叉评审第 1 轮（2026-11-05，同一 codex 会话，只读）

评审对象：合并 M1–M6 之后的 design.md。结论：「骨架（管理面串行、热路径 mailbox、保留 Task 闭包）可以保留；A 类问题修正并补上确定性交错测试后才能作为实现依据」。
codex 明确确认：热路径不经过 manager 的理由成立，不要求改成它的全 manager 模型。

| # | 问题 | 处理（design.md 位置） |
|---|------|------------------------|
| A1 | `exec` 交接边界是整个任务；任务包装在业务回调之前（Disconnect 的 `UnregisterStream`）或之后（Connect 的 `RegisterStream`、`RequestClose`）修改框架状态，这些写不经过交接 | `ManagedObject.mu` 保护 stream 列表、`destroyed` 与关闭请求；`Destroy` 之后的注册关闭该 stream；`ManagedObjectI` 契约写明 `Destroy` 可能与卡住的任务并发（§3.3、§10.2、§13） |
| A2 | manager 退出后「不等名额直接 Destroy」破坏并发上限；已在等 grant 的 worker 挂死 | 删除降级路径；manager 只在「停机扫描完成且 `live == 0`」时退出，`WaitStop` 可以先返回（§12.3、§12.9） |
| A3 | 等名额时被窃取，撤销申请晚于 kill 的 Destroy，空出的名额被发给不会使用它的申请者 | manager 独占的 queued / granted / retired 状态；kill 路径开始时就 `retire`（§9、§10.2） |
| A4 | 分块扫描后，`live == 0` 时 manager 可能在停机扫描完成前退出，墓碑未删、Stop 永久等待 | 退出条件加入 `stopScanDone`；扫描完成前 `WaitStop` 不开始停滞计时；合并请求保留全部等待者（§12.1、§12.3） |
| A5 | 有界 inbox 下 Kick 不可能同时「不阻塞」又「不丢」 | Kick 不经过 manager，直接在 mailbox 置可合并信号（§3.2、§12.4） |
| A6 | 不断自我补充的控制任务可以饿死排空与 Destroy | 控制任务与标准条目交替执行；await-permit 每次唤醒先查名额与 kill（§4.5、§6.2、§6.5） |
| A7 | bypass 的关闭经按 key 的异步 Kick，可能关掉同 key 的下一代实例 | bypass 同样 `RequestClose`，由 worker3 的 `TryExecute` 在 bypass 返回后给准入它的那个 worker 置 close（§7.2） |
| B1 | 墓碑的异步登记、注销与计数没有闭合 | `tombs` 计数只在「变成墓碑」与「按身份删除成功」时增减；堆只决定何时尝试删除；迟到的 `tomb` 消息先核对 map（§8.3） |
| B2 | 分块扫描只保证「最终关闭」，不保证「扫描期间完成 Init 的对象不先执行业务」；Init 后开 gate 只查了 kill | 措辞收紧（§12.2）；开 gate 同时检查 close 与 kill（§6.3） |
| B3 | `IterateShard` 是通用入口，满队列只能证明积压 | 改称「控制积压」告警，日志带最老任务的等待时长（§4.2、§15） |
| B4 | 停机时 dispatcher 的续锁 ticker 随 ctx 停止，「一直续锁到 Destroy」不成立 | 改为已知限制（§12.8、§18） |
| B5 | 恰好一次的论证漏了「已取出未调用」的条目；测试需覆盖任务包装的前置 / 尾声写入，区分符合冻结前提与任意竞争的 Kill 用例 | 论证改为三种归属（§4.3）；test-design.md §4、§9 增补 |
| C1–C5 | 热路径、Task 闭包、Kill 豁免名额、负缓存满时退化、stream 分阶段：均可接受，但措辞要准确 | `DestroyConcurrency` 改称普通 Destroy 上限、INV-12 限定范围、增加 `backoff_rejected_total`、stream 承诺收紧为「正常关闭时已入队的消息被处理」、Destroy 返回不等于远端锁已释放（§9、§16、§15、§6.5、§18） |

---

## 7. codex 交叉评审第 2 轮（2026-11-06，同一 codex 会话 turn 5，Fast 模式，只读）

评审对象：第 1 轮修订 + 用户确认的 Q15 / Q19 / Q20 + 重写的 §8（业务退避策略）。
结论：「骨架可以保留，但先修复 CAS 准入事务、遗忘判定与堆空间边界、manager 最终事件收尾这几项 A 类问题，再进入实现；不需要推翻热路径并行或业务自定退避的方向」。

第 1 轮复核：A3、A5、A6、A7、B2–B5 已解决；A1 原则上解决（需规定锁作用域，见本轮 B1）；A2、A4、B1 的原故障已解决，但新 CAS 路径与退出收尾引出本轮 A1、A4。

| # | 问题 | 处理（design.md 位置） |
|---|------|------------------------|
| A1 | 停机扫描「先收集墓碑、出锁后删除」，其间 Dispatch 用 CAS 把墓碑替换成新 worker，扫描删除失败且不再访问该桶 → 新 worker 漏关；CAS 发布与 `live++` 之间也有窗口 | 新建与墓碑替换统一为 `admit`：在桶写锁内复查 `closed`、判定逻辑期限、继承计数、`tombs--`、`live++` 并发布；map 新增 `Compute`（§8.3、§13、§19 Q22）；迁移后置条件收窄到「扫描到达时已在桶中的对象」（§16 INV-15） |
| A2 | `tombs` 有界不代表遗忘堆有界，`ttl <= 0` 的快速重试按「速率 × 窗口」堆积旧项 | 堆长度超过 `2 × MaxFailureRecords` 时按身份重建，均摊 O(1)（§8.4） |
| A3 | 是否继承计数取决于 GC 时机；Kick 把已到期墓碑的 `until` 改为现在反而推后 | `admit` 按逻辑遗忘时刻判定，GC 只做物理回收；Kick 用 `until = min(until, now)`；物理回收的滞后及其预算占用写明（§8.2、§8.4） |
| A4 | `live == 0` 只说明最后消息已发出，manager 可能带着未处理的 `retire` 退出 | 退出前非阻塞排空 inbox、校验名额账本归零；调用方在发送与等待回复两阶段都与 `done` select（§12.9） |
| B1 | `ManagedObject.mu` 必须只保护元数据，否则 `Destroy` 持锁回调 `ss.Close` → `UnregisterStream` 自死锁 | 写明锁内只操作元数据、出锁后再关闭 stream / 调用户 Destroy / 释放锁 / 发 HALTING（§10.2、§13） |
| B2 | 连续次数应按「重试准入」定义 | 采纳（§8.2）；归零清单补上「Init 期间收到 close / kill」 |
| B3 | 旧记录的扣额要在新 Init 之前；`tombs` 只在静止点等于墓碑数 | `tombs--` 在 `admit` 的临界区内；INV-12 改为审计点相等（§8.4、§16） |
| B4 | Kick「不阻塞」应改为「不等待 manager / worker」；bypass 关闭转发须覆盖 panic | 措辞修正（§3.2、§12.4）；收尾放进 `TryExecute` 的 defer、仍在 gate 计数内（§7.2） |
| B5 | §8 应集中为一个按 key 的转换；仓库的 `CompareAndSwap` 未设 `WithEqualFunc` 时恒返回 false | 同 A1，不再使用 `CompareAndSwap` |
| B6 | 测试稿补本轮交错，清理「bypass 经 Kick」「停机中 CheckAndKick 立即返回」等旧描述 | test-design.md §4（INV-11、INV-12）、§7、§8、§10 |
| C | Q3 措辞（`exec == user` 不能证明已卡死）；续锁限制不能以 24h TTL 推断无风险；控制积压旧措辞 | §10.3、§19 Q3、§12.8、§4.2 |

codex 对 §19 的意见：Q3 改措辞（已改）；Q5 默认值可保留、窗口按 B2 语义；Q12 建议纳入；Q17 支持「结束退避、保留计数」，但不得延长（已按 `min` 处理）；Q21 同意放在 `worker3.Config`。

---

## 8. codex 交叉评审第 3 轮（验证轮，2026-11-06，turn 6，Fast 模式，只读）

结论：第 2 轮 A1、A3 通过；A2 方向通过、界需校准；A4 遗留消息已补，但退出排空有活性缺口。「补上退出期有界排空，并校准接口、堆边界和测试说明后，可以作为实现基础」。

| # | 问题 | 处理 |
|---|------|------|
| A | 退出前「排空到空为止」可被不断重复的 Stop / CheckAndKickObjects 无限续填，`done` 永不关闭 | 只处理进入退出流程时 inbox 中已有的 `n` 条（必要的 worker 消息都在其中），之后的调用经 `done` 返回（§12.9、INV-11） |
| B1 | `Compute` 沿用的回调限制禁止「加别的锁」，与 `admit` / 扫描持 `w.mu` 冲突 | 修订包注释：允许调用方保证顺序的短叶子锁临界区；`newWorker` 在锁内只分配元数据；在锁内取一致快照（§8.3、§13） |
| B2 | 「超过 2M 再重建」瞬时为 2M+1；重建成本口径；压缩须清零尾槽 | 改为入堆前检查，任何时刻 ≤ 2M；写明 O(log M) 与均摊额外代价；清零尾槽（§8.4） |
| B3 | 退出时 inbox 仍可能有未消费的 `permitReq`（申请后被窃取） | 退出排空用完整处理器、不再启动扫描，`permitReq` 与随后的 `retire` 一起结算（§12.9） |
| B4 | INV-12 仍写 CAS；堆测试的观察边界；「重试开始」应指 `admit` 提交时刻 | test-design.md INV-11 / INV-12 同步；§8.3 写明 `now` 在准入临界区内采样 |

---

## 9. codex 确认轮（第 4 轮，2026-11-06，turn 7，Fast 模式，只读）

结论：「第 3 轮的 A、B1–B4 均已解决；限定范围内未发现遗留或新引入的实际问题，设计条款、不变量与对应测试已对齐。**可以作为实现基础。**」
codex 交叉评审至此结束。

---

## 10. 2026-11-09 用户主导的重构（codex 评审后）

用户意见与决定：
1. 「锁 + 队列 + 无阻塞 notify」是否有性能问题需要测试 → 微基准见 findings.md P8：RPC 形态与 v1 差距 ≤ 15%，过载时需「满时无锁快速失败 + 每任务一次加锁 + 只在停泊时 notify」，内存约为 v1 的 1/30。
2. 控制面不需要真正的队列，kick / kill 只要标志；tick 也可以是只保留最新轮次的标志。
3. `IterateShard`（含续锁）走普通队列，只要不因队列满被拒（变长队列正适合）。
4. 同意取消 worker → manager 的全部消息。

design.md 相应改动：§3（单向通信、同步原语）、§4（一条队列 + 标志、卡死判定、热路径开销）、§5、§6、§8.3–§8.4（墓碑由 manager 扫描回收）、
§9（Destroy 名额改为信号量）、§10、§12（manager 只接收调用方请求，停机扫描完成即退出；`WaitStop` 用 `allDone`）、§13–§19。

因此作废的评审结论与机制：控制任务队列及其积压告警（第 1 轮 B3）、交替规则（第 1 轮 A6）、名额三态表与提前 retire（第 1 轮 A3）、
manager 必须活到 `live == 0`（第 1 轮 A2）、遗忘堆及其上界（第 2 轮 A2、第 3 轮 B2）、迟到 `tomb` 消息核对（第 1 轮 B1）、
退出前排空 inbox 与账本校验（第 2 轮 A4、第 3 轮 A / B3）。这些问题不是被修补，而是随反向消息一起消失。

---

## 11. codex 交叉评审第 5 轮（2026-11-09，turn 8，Fast 模式，只读）：评审 §10 的重构

结论：「总体架构可以保留；须先修复 A 类问题并补齐交错测试，才能作为实现基础」。codex 确认：删除 worker → manager 消息后，permitReq/retire、墓碑堆、迟到墓碑消息、退出前排空 inbox 等旧问题确实消失；
单队列统一封口的恰好一次论证成立；遗忘扫描与 `admit` 未发现新漏洞；`w.mu → ManagedObject.mu` 没有新增锁环。

| # | 问题 | 处理（按用户要求直接修改 design.md） |
|---|------|------|
| A1 | `admit` 读到 `closed == false` 后、`live++` 前，Stop 置位、最后一个旧 worker 把 `live` 减到 0 并关闭 `allDone`，`WaitStop` 提前返回 | `allDone` 以停机扫描完成（`done`）为屏障：worker 减到 0 时检查 `done`，manager 关闭 `done` 后再读 `live`，同一个 `sync.Once`（§12.3、INV-11） |
| A2 | 陈旧 `notify` 被当作 kill，普通关闭以 ForceKill 绕过名额 | `notify` 只表示「重新检查」；入睡前的条件检查与置 `parked` 在同一临界区；每次等待返回都在锁内复查（§4.4、§6.5、§9） |
| A3 | kill 与令牌同时就绪时 `select` 选中令牌，kill 被忽略 | 拿到令牌后在 `w.mu` 内复查 kill：有就归还令牌走 kill 路径，否则同一临界区置 `state = destroying`（§9） |
| A4 | Tick 执行时间超过 tick 周期时，tick 永远优先，队列（含续锁）被饿死 | 刚执行完 tick 且队列非空时，下一项先取队列条目（§4.5、INV-14） |
| B1 | 队列恰好满时封口，`bizHint` 仍为容量，封口后的请求得到 `ErrObjectBusy` 而非封口错误 | 封口时把提示置为 `-1`，之后不再更新（§4.6） |
| B2 | FIFO 承诺与测试断言过强 | 改为「尽力而为、不饿死」，写明线性化点；删除按进入 await-permit 顺序断言 Destroy 顺序的测试（§9、INV-7） |
| B3 | 卡死判定没有时间依据（连续公开 Tick 会误报）；只给 running 置位，覆盖不到 Init 卡住 | 按滞留时间判定（`tickSince`）；init 阶段同样置位、Init 后才执行（§4.2、§12.5） |
| C | 「18h」只是名义余量，大批量关闭的名额排队与慢 Destroy 也会消耗它 | §12.8、§18 措辞修正 |

测试稿：上述交错全部要求用门闩 / 挂钩构造成确定性用例（test-design.md §4 INV-7 / INV-11 / INV-14、§5、§15）。

---

## 12. codex 确认轮（第 6 轮，2026-11-09，turn 9，Fast 模式，只读）

结论：「第 5 轮 A1–A4、B1–B2 已解决；`allDone` 的扫描屏障与 `sync.Once` 仲裁、令牌复查与 `state = destroying` 的临界区成立；慢速墓碑回收没有新增正确性依赖。
A 类：无。**可以作为实现基础**，以下指标与契约表述应同步修正。」已直接改入 design.md：

| # | 问题 | 处理 |
|---|------|------|
| B3 | 卡死判定按「tick 标志滞留一个周期」与交替规则冲突：worker 刚回过循环、两个回调都短于周期时也会误报 | 改为按同一个回调的执行进度判定：worker 每取一项把 `execSeq` 加一（不读时钟），manager 每轮置 tick 时探测，两次探测间 `execSeq` 不变且仍在执行回调或 Init 才算卡死（§4.2、§12.5、§15、INV-14） |
| B | INV-11「`WaitStop` 不会在仍有对象未结束时返回」与停滞超时、硬上限冲突 | 改为「不会误判全部完成而提前返回；超时允许带剩余对象返回」 |
| C | 「18h」应以最后一次成功续锁后的剩余 TTL 为准 | §12.8、§18 措辞修正 |

---

## 13. Fable 5.2 接手评审（2026-11-10）

范围：通读需求原文、v1 / dispatcher / middleware / stream 代码、findings 与历次评审记录后，评审 2026-11-09 版 design.md（快照在 `archive/design-20261109.md`）。
结论：骨架（每对象一个 goroutine + mailbox、单向通信、封口与恰好一次、`exec` 交接、信号量名额、`allDone` 屏障）成立，核心协议没有发现新的正确性漏洞；
问题集中在**前几轮重构之后没有跟着收敛的部分**——为已经不存在的约束保留的机制，以及一处从 v1 继承下来的行为缺陷。

### 13.1 已改入 design.md 的调整

| # | 发现 | 调整（design.md 位置） |
|---|------|------------------------|
| F1 | **墓碑是 §8 复杂度的来源，而不是退避本身**。失败的 worker 留在 worker 表里充当记录，于是：所有扫描、`Exist`、`Count`、tick、淘汰、`IterateShard` 都要识别并跳过它；替换它需要给 map 新增 `Compute`；计数要「预留—撤回—按身份扣减」的 `tombs` 协议；回收要周期性扫整张 worker 表；停机 / 迁移扫描要「先收集、后按身份删除」；Init 期间登记了关闭就得放弃记录。历次评审里 §8 相关的问题（第 1 轮 B1，第 2 轮 A1–A3、B2、B3、B5，第 3 轮 B1、B2、B4）几乎都是这些交互 | 改为独立的**失败表**（一把锁、一张 `key → {failures, until, err, routeKey}` 的 map）。正确性只靠两条顺序规则：失败的 worker 先写记录后摘除；准入在桶写锁内查表。不再有 tomb 状态、`Compute`、`tombs` 计数、对 worker 表的回收扫描；`GetOrSetAndDo` 就够用。对外语义（策略签名、连续次数按准入判定、预算满时不保存、Kick/Kill 结束退避并保留计数）不变（§8、§3.3、§13） |
| F2 | **halting 中 `Dispatch` 仍然入队**（沿用 v1）：新 RPC 入队后才被包装转成 `ErrHalting`，它们与 stream 尾部消息争用同一个 `QueueSize`。RPC 流量大的对象在 halting 中队列被注定失败的 RPC 填满，尾部消息拿到 `ErrObjectBusy` 被丢弃——正好破坏 halting 要保护的东西。另外 halting 中到达的 cast 先向客户端应答 `ErrCast`，执行时再被包装静默丢弃（findings C21） | 入口分两级关闭：halting 开始即关闭 `Dispatch`（直接 `ErrHalting`，不入队），`TryDispatch` / `IterateShard` 到封口才关闭。与需求原文一致：RPC 可以在服务端直接报错，分段停止只为 stream（§4.1、§5、§6.2、INV-9）。**改变对外行为**：直接调用 `Dispatcher.Dispatch/Process` 的用户任务在 halting 中不再执行（§19 Q27） |
| F3 | **卡死判定绑在 tick 周期上**：周期短（如 1s 的游戏逻辑 tick）时，一次 1.5s 的慢 DB 调用就被报成卡死；周期长（1min）时 1–2 分钟才发现；`TickDuration = 0` 时完全没有信号。同时 Destroy 慢有一个每次 Destroy 启停的定时器，bypass-wait 有一个周期 Warn，三套机制回答的是同一个问题 | 独立的进度探测：`exec` 增加 `life`（不可窃取的生命周期步骤），worker 每开始一个步骤 `execSeq++`；manager 按 `StuckThreshold`（默认 10s）分片扫描，同一步骤跨过两次探测即报 `stuck_total{phase}`。取代 tick 驱动的探测、`DestroySlowThreshold` 定时器与 bypass-wait 的周期 Warn；tick 标志只给 running 的 worker（§4.7、§12.7、INV-18、§19 Q28） |
| F4 | **分块扫描是遗留物**：采纳它是为了不让 O(N) 扫描推迟 manager 的名额发放；名额在 2026-11-09 改成信号量之后，manager 已经没有怕被推迟几十毫秒的事件，但扫描任务、迁移请求合并、停机接管迁移这些规则留了下来。上一版 §18 末尾还写着「可按桶分摊，作为后续优化」，与 §12.1 自相矛盾 | 每个事件处理到底，一次扫描就是对所有桶的一个循环（§12.1–§12.3）。删除扫描任务、合并与接管规则 |
| F5 | `advise` 标志与 worker 侧复核只把「置位到处理之间到达请求」的窗口缩小了几微秒；manager 置位时本来就持有 `w.mu`，可以在同一个临界区里确认空闲 | 淘汰扫描复查后直接置 `close(IdleKick)`；标志只剩 kill / close / tick（§4.2、§12.6） |
| F6 | `lastActive` 要求开启淘汰时每个业务任务读一次时钟 | 访问位（CLOCK）：worker 取业务条目时置一个 bool，扫描时清位并记 `idleSince`。热路径零开销，空闲时长分辨率为一个 `EvictDuration`（§12.6） |
| F7 | 关闭请求放在 `ManagedObject.mu` 下，worker 每个任务后要在 `w.mu` 内再取一把锁，并形成 `w.mu → ManagedObject.mu` 的嵌套 | 关闭请求改为原子量；`ManagedObject.mu` 只保护 stream 列表与 `destroyed`，不再与 `w.mu` 嵌套。锁顺序只剩从桶锁出发的两条边（§3.3、§7.2、§10.2） |
| F8 | v1 每次 `Dispatch` 拼接 `ns + ":" + objectKey`；上一版为 C18 的歧义在派发路径上增加了「Namespace 含 `:` 返回 `InvalidArgument`」的检查 | worker 表改用 `(namespace, objectKey)` 结构体 key：不拼接、不分配，派发路径上不可能撞 key；`Kick` 的字符串按第一个 `:` 切分（§4.6） |
| F9 | 文档没有交代「限制 Destroy 并发」的另一面：关闭中的对象对 `Dispatch` 返回 `ErrHalting`，客户端重试预算约 4.5s（findings C20）；批量迁移时排在名额队列后面的对象会超过它。v1 实际不限并发，所以没有这个现象 | 写入容量规划与已知限制（§6.6、§9、§18） |

### 13.2 需要用户决定、尚未改动

| # | 发现 | 建议 |
|---|------|------|
| P1 | 关闭信封只在进程内被消费（handler 返回 → 同一进程的 middleware 立即解包），它从不需要上线路。`ErrorInfo` 编码带来了外层 code 替换、版本与畸形处理、所有出口解包、跨服务级联与混合版本泄漏这一整串问题，而它们都源于「让它能被序列化」这个并不需要的能力 | 改为进程内错误类型：`CloseObject(result)` 返回包装值，`errors.As` 识别，API 与用法不变。因为 Q1 确认过信封编码，本轮只在 design.md §7.1 与 §19 Q29 中提出，未改写 |

### 13.3 核对过、维持原设计的要点

- 恰好一次论证（§4.3）在入口两级关闭下仍然成立：closing 只是让 `Dispatch` 提前得到错误。
- `allDone` 的屏障与 `sync.Once` 仲裁（§12.3）在去掉分块与墓碑后不变，停机扫描反而更简单（只置标志）。
- Kill 的交接（§10.2）：`ManagedObject.mu` 仍然需要——被窃取任务的前置 / 尾声写入与窃取者的 `Destroy` 之间必须有同步边，即使满足「Kill 期间不醒来」的假设，
  事后醒来的写与 `Destroy` 的读写在内存模型下仍是竞争。
- 路由类错误不咨询退避策略：`ErrWrongFlag` 的快速重试正是新 owner 等待旧实例释放锁的方式，退避会把交接拖长到 TTL。
- 续锁留在 dispatcher、走普通队列且不计容量；Kill 豁免名额；名额不设租约超时。

---

## 14. codex 交叉评审第 7 轮（2026-11-10，turn 10，Fast 模式，只读）：评审 §13 的调整

结论：「总体架构可以保留；补齐 A1 的准入线性化契约，并修正操作边界和探测规则后，可以作为实现基础」。codex 确认：两级关闭、正常路径的 Init 单飞、令牌交接及 `allDone` 屏障成立；
框架内 `Dispatch` 的调用方只有 RPC、cast 与 stream Connect，没有依赖「halting 中 Dispatch 仍入队」的路径。

评审进行中 Fable 自查先补了三处（codex 评审时已看到）：Init 期间登记了 close / kill 的 worker 撤销自己的失败记录（否则跨过环更新的 Init 会在迁移清表之后留下不属于本节点的记录）；
kill 路径的第一个临界区置 `state = destroying`；Q27 写明受影响的自投递用法。

| # | 问题 | 处理（已改入 design.md / test-design.md） |
|---|------|------------------------------------------|
| A1 | 准入在桶写锁内采样 `now`、随后才取表锁读记录：清扫可以插在两者之间删除记录，一次在 `forgetAt` 之前的准入丢掉计数——结果取决于清扫是否运行 | 时间采样与读记录放进**同一个表锁临界区**，字段在锁内复制出来；清扫也在表锁内采样。准入的时刻定义为它取到表锁的时刻；删除「表锁只负责不同 key」的说法（§8.3） |
| B1 | (a) `inherited > 0` 才删除：旧记录已过 `forgetAt` 未清扫时，成功后记录留在表里占预算；(b) 失败的 worker 写完记录、封口后到摘除前，Kick / Kill 只看到已结束的 worker，退避结束不了 | (a) Init 成功且表非空就删除该 key 的记录；(b) Kick / Kill 在置标志之外，表非空时总是结束该 key 的退避（§8.3、§8.4） |
| B2 | 「跨过两次探测」不等于经过了一个阈值：`ShardedTicker` 的事件有缓冲，manager 被长扫描推迟后可能连续处理同一分片的两个事件，把刚开始的回调误报成卡死 | 探测记录首次观察到该 `execSeq` 的时刻，持续时间达到 `StuckThreshold` 才判定；发现延迟改述为「通常 1–2 个阈值，可能更晚、不会更早」；测试不再断言分片事件不丢（§4.7、§12.7、INV-18） |
| B3 | 统一探测有两处盲区：停机扫描后 manager 已退出，之后卡住的收尾不再被探测；窃取者的收尾处于 `exec == stolen`，也不在范围内 | 写明覆盖边界；`WaitStop` 放弃等待时列出剩余对象的 key 与阶段；窃取者的收尾以 Kill 调用不返回为信号，`stolen` 保持终态（§4.7、§12.3、§18） |
| B4 | 自查时加的「`exec != idle` 也刷新 `idleSince`」会把 tick、维护任务算成活跃：扫描与 tick 的节拍对齐时，只有 tick 的对象永远达不到空闲阈值 | 撤回；改为业务回调返回后在已有临界区里再置一次访问位，长任务结束时仍算刚刚活跃，tick 不参与（§12.6、§6.4） |
| B5 | 结构体 key 允许 `("a:b","c")` 与 `("a","b:c")` 同时存在，而 `Dispatcher.Destroy("a:b","c")` 生成的字符串被切成后者——关错对象 | Namespace 含 `:` 在**新建时**返回 `InvalidArgument`（`admit` 内校验一次，热路径不检查）；测试相应调整（§4.6、§5、§8.3） |
| C | 「封口临界区内删除记录」与「两把锁都是叶子」冲突；INV-15 的即时后置条件过强；测试门闩位置；「迁移不影响续锁」不准确 | 撤销在出 mailbox 锁之后、摘除之前执行，锁图补上 `ScopedWaitGroup` 的锁（§3.3）；INV-15 改为「不向之后的准入遗留」；测试门闩放在封口之后；§12.2 改为「至多推迟一次扫描的时间」 |
| Q29 | 同意改为进程内错误类型；但不能整体删除出口处理——非委托或无 routeKey 的 handler 返回 `(resp, CloseObject(nil))` 时仍须还原结果，否则 gRPC 看到非 nil 错误；中途被转换成 status 会丢失本地标记 | Q29 与 §7.1 的说明据此修正：删除的是编码、版本、畸形处理与级联 / 混合版本的防护，保留「所有返回路径还原结果」 |

---

## 15. codex 确认轮（第 8 轮，2026-11-10，turn 11，Fast 模式，只读）

结论：第 7 轮的 A1、B1(a)、B3–B5 已解决，B1(b) 的封口后窗口已修复；`WaitStop` 的诊断扫描没有新增锁环（按「桶锁 → `w.mu`」复制 key、state、exec，出锁后记日志，清单是近似快照）。
「修正以下 A、B 及契约表述后，可以作为实现基础」。已全部改入：

| # | 问题 | 处理 |
|---|------|------|
| A | Init 失败的路由类早退路径绕过了「撤销记录」：延续旧记录（次数 3）的重试期间收到 Kick、随后以 `ErrWrongFlag` 失败，旧记录留了下来，与 §8.2「Init 期间登记了关闭 → 计数归零」矛盾 | 「封口时看到 close / kill → 出锁后删除该 key 的记录」放进**所有** Init 失败共用的收尾（§8.1、§8.3）；补测试 |
| B | 探测用分片事件开始时的时间作为观察时刻：之后才开始并被观察到的回调，下一次探测会按整个间隔计算而早报 | 记下新 `execSeq` 时在该 worker 的锁内读时钟作为观察时刻；比较用的当前时间仍每个分片事件读一次（只会偏早）。两者都保证只会晚报（§4.7） |
| C | §8.4「保留次数」要写明三个窗口的不同结果；§3.3 说 `Begin` 不持 `w.mu` 而 §6.3 写成在锁内；Q29 说明里「结果仍然正确」不成立 | §8.4 按 Kick / Kill 到达时刻分三种结果；§6.3 改为锁内读标志、出锁后 `Begin`（中间到达的关闭请求只让 bypass 短暂开放，无害），锁图不变；Q29 写明取舍：进程内标记只经得起 `%w` 包装，重新构造错误的拦截器会连 `CloseObject(nil)` 的成功结果一起丢掉 |

**第 9 轮（最终确认，turn 12）**：A / B / C 均无。codex 核对了 §6.3「出锁后 Begin」：出锁到 Begin 之间 `exec = idle`，Kill 只能登记标志、不能窃取；`w.mo` 的写入先于 Begin，
`ScopedWaitGroup` 的锁仍保证成功准入的 `TryExecute` 看得到初始化结果；期间准入的 bypass 也会在 Destroy 前被等待完成。结论：**可以作为实现基础**。

---

## 16. 用户对 §19 的答复与随之的调整（2026-11-10）

用户逐条答复了 design.md §19（原话保存在会话记录中）。

| # | 答复 | 处理 |
|---|------|------|
| Q27 | 接受 | 已在设计中 |
| Q28 | 询问机制：是否向 worker 发探测信号、何时探测、判定后做什么 | 已解释（不发信号，manager 周期性读取进度计数；只告警、不自动 Kill），等确认 |
| Q29 | 确认：「一个特殊的包装 error 的 error，更好地传播任务返回的 error 与任务结束处理」 | §7 改写为进程内的关闭标记；删除 `ErrorInfo` 编码、版本与畸形处理、级联防护；保留「所有返回路径还原结果」 |
| Q2、Q3、Q4、Q6、Q10、Q12、Q13、Q17 | 接受 | 记入已确认；Q12 的 C10 修复纳入 §13 |
| Q11 | 实现时再给指示 | 保持待定 |
| **Q14** | **不接受**：「Kill 是最后兜底逻辑，不能被任务行为阻塞」 | Kill 不再等在途 bypass（回到 v1 的语义）：kill 路径只 `bypass.End()`；bypass-wait 改为可窃取（`exec` 的两个值相应改名为 `stealable` / `pinned`，前者的含义是「worker 被业务代码拖住」）。`Destroy(ForceKill)` 可能与在途 bypass 并发：框架状态无竞争（bypass 只读 Init 后不变的字段、写原子量与带锁的字段），业务状态归入 Kill 的危险契约（§6.5、§10、INV-10） |
| Q16 | 要求简单解释 | 已解释，等确认 |
| Q18 | 阶段二问题单独成文，worker 重构完成后再讨论；先判断与重构的相关性，相关性高的提前处理 | 新建 [open-issues.md](open-issues.md)（判断标准 + 14 项）。判定相关性高并提前处理的两项：O1（C9，`BeginDestroy` 不再同步发送 HALTING——INV-8 以它为前提，且它让对端的流控就能造成「关不掉也杀不掉」）、O2（C10，即 Q12）。其余遗留 |

Q14 的推论：上一版「等在途 bypass」是 codex 在最初对比时提出、Opus 采纳的（§3 表格、M3），理由是避免 bypass 读者与 Destroy 并发。用户的判断是这类竞争属于 Kill 的危险契约，
不值得为它让 Kill 可能永远不返回。这也改变了对「什么不可接手」的划分：只剩 Init 与 Destroy 两个业务生命周期回调（接手会泄漏锁或重复销毁），
以及按契约立即返回的 `BeginDestroy`。

---

## 17. codex 交叉评审第 10 轮（2026-11-10，turn 13，Fast 模式，只读）：评审 §16 的调整

结论：「Q14 不等 bypass 的方向可以成立；默认 bypass 路径的框架状态审计通过（读的是 Init 后不变的 `w.mo`、`m.object`，关闭请求是原子量，mailbox 与 `ScopedWaitGroup` 各自加锁）。
但 Kill 的完成路径和后台 HALTING 的退出证明仍有缺口，补齐后才能作为实现基础」。已全部改入：

| # | 问题 | 处理 |
|---|------|------|
| A1 | kill 路径先同步「以错误完成排队条目」再 Destroy：排队任务的闭包在错误分支里阻塞（如向无人接收的 channel 发送），Kill 就卡在 Destroy 之前，第二个 Kill 也无能为力。Init 失败后卡在错误回调同理 | 确立一条规则：**生命周期的收尾不等「以错误完成」**。kill 路径把取出的条目交给单独的 goroutine；Init 失败的 worker 先摘除自己、后完成排队条目。`core.Task` 注释写明 `err != nil` 时必须立即返回（§4.3、§6.1、§8.1、§10.2、§10.3、INV-2、§18） |
| A2 | worker 排空后、进入 bypass-wait 之前 `exec == idle`，此时 Kill 只能登记标志；worker 随后直接进入不监听 `notify` 的 `Wait`，登记的 Kill 永远得不到处理 | 进入 bypass-wait 的临界区里先查 kill 再发布 `stealable`；`Wait` 返回后的第一个临界区先查 `stolen`；取名额在这之后（§6.5） |
| A3 | D11 的退出链（`Destroy` 关闭 stream → RPC 结束 → 阻塞的发送返回）不总成立：`ss.Close()` 只取消派生 ctx，若 RPC goroutine 正卡在自动发送 CONNECTED 上（与后台 HALTING 争发送锁），RPC 结束不了，后台 goroutine 永久泄漏 | Connect 任务先确认 CONNECTED、后登记 stream（即把 C15 / O7 一并提前）：stream 对 worker 可见时确认已完成，RPC goroutine 的自动确认是空操作。只改 dispatcher（§6.5、§13、Q30、open-issues.md O1 / O7、findings D11） |
| B1 | 关闭标记「透过 `Unwrap` 看到的就是原结果」说得过强：`CloseObject(nil)` 的 `status.Code` 是 `Unknown`；被包装的 status 经 `status.FromError` 后 message 变成外层 `Error()` 的文本 | 标记另外实现 `GRPCStatus()`（返回 `result` 的 status，`nil` 结果返回 nil）；文档把「还原后结果不变」与「未还原时的降级表现」分开写、分开测（§7.1） |
| B2 | HALTING 挪到新 goroutine 后，它的 panic 不再被 worker 对 `BeginDestroy` 的 recover 接住 | 后台发送逐次 recover；`done` 由独立的等待关闭（§13） |
| B3 | O4、O5 可以遗留，但不能理解为小改：丢锁后若要停止执行业务需要强停语义；封口后续锁会影响排空协议，更可行的是 ObjectManager 独立维护租约 | 作为「后续方案要记住的约束」写入 open-issues.md |
| C | §6.3 残留「kill 路径等在途 bypass」；Wait / Kill 竞争的测试漏了第三种结果；INV-8 约束的是进入 sealing 的时间 | 已修正 |

**第 11 轮（确认轮，turn 14）**：A 类无。A1、A2 与 D11 死锁的修法成立——失败记录的写入 / 撤销仍在摘除之前，旧 worker 的错误回调与同 key 新 worker 的 Init 并行不破坏单飞；
错误完成的执行者只操作取出的列表。结论：**可以作为实现基础**，并要求收紧以下表述（已改入）：

| # | 问题 | 处理 |
|---|------|------|
| B | 确认状态在发送之前就置位：业务把 `ConfirmConnected` 交给另一个 goroutine 并提前返回时，框架的重复调用只得到「已调用」，HALTING 仍可能抢先 | `ConfirmConnected` 的注释要求业务的确认在 `OnConnect` 返回前同步完成；彻底堵住需要 stream 提供可等待的幂等确认（记入 open-issues.md O7） |
| B | 关闭标记「未还原时与 `result` 一致」对非 status 错误不成立：直接返回 `context.Canceled` 时 gRPC 映射为 `Canceled`，而 `GRPCStatus()` 把它转成了 `Unknown` | `GRPCStatus()` 只在 `result` 是 status 错误时返回它的 status，否则返回 nil，让 gRPC 按普通错误处理（context 错误经 `Unwrap` 仍被识别）；一致性保证限定为 status 错误（§7.1） |
| C | INV-1 应排除异步的错误完成回调；INV-6 应写成「至多一个活动的生命周期 / Init」；INV-2 的「最终都被调用」以回调不阻塞为前提；后台发送的退出是最终保证，不应断言 Destroy 返回时已经退出 | 已修正（§16、test-design） |

---

## 18. 用户对剩余各项的答复（2026-11-10，第二次）

| # | 答复 | 处理 |
|---|------|------|
| Q16 | 不必担心随机 key 撑大失败表：随机 key 应被视为恶意攻击，在业务前侧拒绝，而不是放任。表因历史记录变大可以定期重建拷贝。检查失败表只应在发现 worker 不存在、准备新建之前做，以保证 fast path 的性能 | 删除 `MaxFailureRecords`、表满的降级分支与 `backoff_rejected_total`；清扫后表缩到高水位一半以下时重建一张新 map；正文写明 `Dispatch` 命中已有 worker 时从不访问失败表（§8.3、§8.4、§12.7、§14、§15、INV-12） |
| Q28 | 接受。只打 Warn 是对的，判断卡死是人工工作；日志最好包含接口分类（哪个 rpc / stream / tick / init / destroy） | 探测结果的 `phase` 改为 `kind`，并细分到接口：生命周期步骤与 tick 由 worker3 自己知道；RPC / cast / stream 回调 / 续锁由构造任务的 middleware 与 dispatcher 登记**活动标签**（`ManagedObject` 上的几个原子量，仅用于诊断），worker3 经 `ManagedObjectI.Activity()` 读取（§4.7、§13、§15、INV-18） |
| Q30 | 接受 | 记入已确认 |
| Q11 | 预期是先实现 worker3、移除 worker2；是否替代 worker 要人工复审后确认 | §13 写明：worker2 随 worker3 落地移除（含三份 README 中未提交的 worker2 内容），`standards/worker` 保留并机械更新，取代与否待人工复审 |

至此 design.md §19 没有待确认项。开始开发仍需用户明确授权。

---

## 19. codex 确认轮（第 12 轮，2026-11-10，turn 15，Fast 模式，只读）：评审 §18 的三处改动

结论：**A 类无，可以作为实现基础**。锁内重建不改变「记录写入 / 撤销先于摘除」与「准入在表锁内采样并复制记录」的顺序；活动标签不参与生命周期决策，
字段分别原子访问时的组合撕裂只影响诊断；被窃取的任务清除的是旧 `ManagedObject` 的标签。

| 编号 | 发现 | 核对 | 处理 |
|------|------|------|------|
| B1 | 清扫只在表非空时运行；记录被 Init 成功 / 迁移逐条删到零后，清扫一直被跳过，旧 map 的容量永远不归还 | 成立 | design.md §8.4、§12.7：任何一方删掉最后一条记录时直接丢弃旧 map、高水位归零（O(1)）；test-design INV-12 增加用例 |
| B2 | 活动标签的访问契约没有写明：`Activity()` 的并发要求、Init 期间 `w.mo == nil`、任务包装对 `err != nil`（对象为 nil）的处理顺序 | 成立 | design.md §4.7 增加「访问契约」，§13 两行同步；读取改为「锁内取指针、出锁后调用」，所以 §3.3「`w.mu` 内只调用 `CloseRequested()`」保持不变（codex 建议把 `Activity()` 加入例外，这里选了不扩大例外的做法）；test-design 增加 nil 对象用例 |
| C | test-design §15 仍要求已移除的 worker2 通过 lint / test；与 worker2 对比的基准没有说明基线来源 | 成立 | 改为移除后全仓库通过且无引用；基准使用移除前保存的基线 |

---

## 20. 开发前的同步与 codex 确认轮（第 13 轮，2026-11-10，turn 16，只读）

用户授权开发后、动代码之前，对照仓库根 `compare.md` §4（W1–W5）同步了 design.md（§19 末尾的表）：W2 采纳「bypass 计为活跃」（访问位改为原子量）、
W5 把续锁估算改为 TTL 8h / 周期 2h、W4 记入 open-issues.md O15。codex 评审了这批改动与第 12 轮的三处补充：

| 编号 | 发现 | 核对 | 处理 |
|------|------|------|------|
| A | 长 bypass：准入时的置位被扫描清掉后，bypass 持续超过 `EvictMaxIdleTime` → 对象仍满足可淘汰条件，被置 `IdleKick`；返回时再置位已经撤销不了关闭。与 test-design「长 bypass 返回后不被淘汰」的断言矛盾 | 成立 | 不给每次 bypass 加在途计数（bypass 按约定是短调用）；design.md §12.6 写明「在途的 bypass 不阻止淘汰」这条限制——对象不会在 bypass 脚下被销毁（bypass-wait 等它）；test-design 的断言收窄为「持续时间不到 `EvictMaxIdleTime`」并增加超过时的用例 |
| B | §12.6「热路径零开销」与原子访问位不符 | 成立 | 改为「不读时钟、不取额外的锁，只有一次原子读和偶尔的一次写」 |

其余：访问位的有限写入不会导致永久保活；Kill 之后 defer 写的是旧 worker 的原子位，不影响新实例；删空释放、`Activity()` 出锁读取、worker2 基线、8h / 2h 均已对齐。
结论：**明确长 bypass 的淘汰语义并同步测试后，可以作为实现基础**（已按上表处理）。

---

## 21. 实现评审（codex 第 14 轮，2026-11-11，turn 17，只读）

对象：`standards/worker3` 的实现（另一个 codex 会话的初稿 + Claude 的评审改动）与任务 A 的跨包改动。结论：**核心并发结构可以继续作为实现基础**，下列各项修复后验收。

| 编号 | 发现 | 核对 | 处理 |
|------|------|------|------|
| A1 | `BeginDestroy` 的等待 goroutine 里调用 `RecvDone()` / `Context()`：自定义 stream 的访问器 panic 时无人 recover，进程退出（此前这些调用在 worker 的调用栈内） | 成立 | 接收结束信号改回在 `BeginDestroy` 的调用方 goroutine 上读取，之后才启动后台 goroutine；新增用例 |
| B1 | 失败表重建用 `maps.Clone`，沿用原表容量，实际没有缩容 | 采纳（不依赖运行时的实现细节） | 改为按当前长度 `make` 后拷贝 |
| B2 | `Stop` 之后失败记录留在共享的 `failure_records` 指标上 | 成立 | 停机扫描后清空并关闭失败表，指标扣回；关闭后的写入被拒绝（覆盖跨过 `Stop` 的 Init 失败）；新增用例 |
| B3a | bypass / halting 竞态用例等 handler 进入门闩后才关闭对象：旧实现的 halting 读取发生在进入 handler 之前，被门闩排在写入之前，回退也能通过 | 成立 | 只等到「bypass 已准入」（访问位），不等 handler 进入；回退 `tryBypass` 的旧写法后该用例报 DATA RACE，已验证 |
| B3b | 「窃取后静默」用例只等回调返回，断言可能早于 runner 回到 `next()`；`CloseRequested()` 的调用没有计数 | 成立 | 增加只读的测试挂钩 `stolen_exit`，等 runner 真正退出后再断言；`fakeMO` 统计 `CloseRequested()` 的调用 |
| B4 | 准入屏障用例强求首次 `Dispatch` 成功；放行后停机扫描可能先把新 worker 带进 halting，此时 `ErrHalting` 是合法结果 | 成立 | 断言放宽为 nil 或 `ErrHalting` |
| C | `Manager.shard` 每轮扫描产生 O(N) 的临时分配 | 成立（1 万对象的迁移扫描 212 KB / 2317 次分配） | manager 循环的扫描复用一个快照缓冲（`scanner`）；公开的 `Tick` / `IterateShard` 与白盒入口各用各的 |

codex 确认成立的实现选择：快照扫描仍满足准入屏障；迁移删除同 key 的新失败记录符合清理语义；`cancel` / `mo` 的交接成立；只在 running 查询关闭请求符合设计。

Claude 自己在评审中改掉的（不在上表）：`TryExecute` 不再 recover 任务的 panic；`objects_total` 的 `init_fail` / `backoff` 互斥；
`BeginDestroy` 每条 stream 独立发送 HALTING、取消不算超时；running 状态下只等 `notify`。
