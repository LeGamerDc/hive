# worker3 工作进度

> 工作缓存文件。每次推进后更新。

## 文件

| 文件 | 内容 |
|------|------|
| [design.md](design.md) | 当前设计（Claude Opus 起草并合并 codex 的 6 项改进；2026-11-10 由 Claude Fable 5.2 接手评审并改写） |
| [design-codex.md](design-codex.md) | codex（gpt-6-astra，reasoning max）独立完成的设计，未参考 design.md；保留原文供对照 |
| [design-compare.md](design-compare.md) | 两份设计的共识、分歧、合并结论、阶段二候选；§6–§12 是 codex 第 1–6 轮评审记录，§13 起是 2026-11-10 接手评审的记录 |
| [test-design.md](test-design.md) | 测试设计 |
| [findings.md](findings.md) | 事实、需求验证、探针、设计依赖的假设（含 codex 发现的 C14–C19） |
| [open-issues.md](open-issues.md) | 遗留问题：worker 重构范围之外的问题、与重构的相关性判断、处置（2026-11-10 按用户要求建立） |
| `archive/` | 被整体改写前的快照：`design-20261109.md`、`test-design-20261109.md`（2026-11-10 接手评审前的版本，可 diff） |

## 已完成

| 日期 | 事项 |
|------|------|
| 2026-11-05 | 阅读根 README、CLAUDE.md、standards/worker、provider、core、dispatcher、middleware、stream、internal、syncx、concurrenthashmap、worker2、review-1103、worker2-dev |
| 2026-11-05 | 探针（仓库副本，未改工作区）：P1 Destroy 并发 20、P2 kick 丢失、P3 halting 饿死、P4b Kill 竞争、P5 bypass/halting 竞争、P6 Init 放大、P7 旧版 ScopedWaitGroup 两个 bug |
| 2026-11-05 | findings.md、design.md、test-design.md 初稿 |
| 2026-11-05 | codex 独立设计（任务 `cx-20261105-220557-36ik4u`）完成 → design-codex.md |
| 2026-11-05 | 对比两份设计（design-compare.md），合并 M1–M6 到 design.md 与 test-design.md，findings 增补 C14–C19 |
| 2026-11-05 | codex 交叉评审第 1 轮：A1–A7、B1–B5、C1–C5，全部处理（记录见 design-compare.md §6） |
| 2026-11-06 | codex 交叉评审第 2 轮进行约 30 分钟后，按用户要求**停止**，未产出结论（会话 `cx-20261105-220557-36ik4u` 仍可 `append` 续用） |
| 2026-11-06 | codex-subagent 脚本新增 `--service-tier fast`（Fast 模式），之后的 codex 任务都用它 |
| 2026-11-06 | 用户对齐：续锁调度留在 dispatcher（Q19）、Kill 不占名额（Q15）、Init 退避策略由业务提供（Q20）。design.md §8 按「业务策略 + 连续失败次数 + 墓碑」重写，§7.1 删除 INIT_BACKOFF 信封；test-design.md 同步 |
| 2026-11-06 | codex 第 2 轮评审重新发起（`append cx-20261105-220557-36ik4u --service-tier fast`，turn 5），范围含新 §8 |
| 2026-11-06 | codex 第 2 轮结论：骨架保留，A1–A4 须先修。已全部处理：`admit` 准入（map 新增 `Compute`）、遗忘按逻辑时刻、遗忘堆有界、manager 退出前排空 inbox；B1–B6 与措辞同步（记录见 design-compare.md §7） |
| 2026-11-06 | codex 第 3 轮（验证轮，turn 6）：A1、A3 通过；补退出期有界排空、`Compute` 回调契约、堆界、退出期 `permitReq`、测试措辞（design-compare.md §8） |
| 2026-11-06 | codex 第 4 轮（确认轮，turn 7）：全部解决，结论「可以作为实现基础」。**codex 交叉评审完成** |
| 2026-11-09 | 用户问 permitReq 的用途；建议名额改为信号量 |
| 2026-11-09 | mailbox 微基准（findings P8，scratchpad 模块 `mbbench`）：RPC 形态与 v1 差距 ≤ 15%，过载需三项优化，内存约 1/30 |
| 2026-11-09 | 按用户意见重构：控制面全部为标志（tick 也是）、`IterateShard` 走普通队列且不计入 `QueueSize`、worker 不向 manager 发消息（Destroy 名额改信号量、墓碑由扫描回收、`WaitStop` 用 `allDone`、manager 停机扫描完成即退出）。design.md / test-design.md 同步，记录见 design-compare.md §10 |
| 2026-11-09 | 墓碑遗忘扫描改为慢速常量（一轮约 10 分钟）：用户指出它不承担正确性 |
| 2026-11-09 | codex 第 5 轮（turn 8）：A1 allDone 提前关闭、A2 陈旧 notify 被当作 kill、A3 kill 与令牌同时就绪、A4 tick 饿死队列，及 B1–B3、C；已直接改入 design.md / test-design.md（用户要求评审后直接编辑），记录见 design-compare.md §11 |
| 2026-11-09 | codex 第 6 轮（确认轮，turn 9）：A 类无，结论「可以作为实现基础」；卡死判定改为 `execSeq` 探测、INV-11 与续锁余量措辞修正（design-compare.md §12） |
| 2026-11-10 | 用户把设计交给 Fable 5.2 继续完成（评审 + 调整）。通读需求原文、v1 / dispatcher / middleware / stream 代码与全部文档后改写 design.md、test-design.md：失败表取代墓碑（F1）、入口两级关闭（F2）、卡死探测与 tick 解耦（F3）、扫描不再分块（F4）、去掉 advise（F5）、访问位（F6）、关闭请求原子量（F7）、结构体 key（F8）、重试预算与容量规划（F9）；findings 增补 C20–C22；记录见 design-compare.md §13 |
| 2026-11-10 | codex 第 7 轮（turn 10，评审上述调整）：结论「架构可以保留」，A1 准入的时间采样须与读记录同在表锁内，B1–B5（成功后删记录 / Kick 的窗口、探测按实际时间、探测覆盖边界、访问位、Namespace 校验）；全部核对成立并改入 design.md / test-design.md（design-compare.md §14） |
| 2026-11-10 | codex 第 8 轮（确认轮，turn 11）：第 7 轮各项已解决；新指出 Init 失败的路由类早退漏掉撤销记录（A）、探测的观察时刻应在 worker 锁内采样（B）及三处表述，已改入（design-compare.md §15）。第 9 轮（最终确认，turn 12）：A / B / C 均无，结论「可以作为实现基础」。**本轮调整的交叉评审完成** |
| 2026-11-10 | 用户答复 §19：接受 Q2、Q3、Q4、Q6、Q10、Q12、Q13、Q17、Q27、Q29；**否决 Q14**（Kill 不能被任务行为阻塞）；Q11 实现时再定；Q18 要求单独的遗留问题文档并提前处理相关性高的项；Q28、Q16 要求解释。据此：Kill 不等在途 bypass、bypass-wait 可窃取（`exec` 改名 `stealable` / `pinned`）；§7 改写为进程内关闭标记；新建 open-issues.md，提前处理 O1（`BeginDestroy` 不同步发送 HALTING）与 O2（streamToken 身份）；design.md / test-design.md 同步，记录见 design-compare.md §16（改动前快照 `archive/design-20261110-before-user-decisions.md`） |
| 2026-11-10 | codex 第 10 轮（turn 13，评审上述调整）：A1 Kill 仍被排队任务的错误回调阻塞、A2 进入 bypass-wait 前缺原子的 kill 检查、A3 后台 HALTING 的退出链在 CONNECTED 竞态下不成立，及 B1–B3；已改入——「生命周期的收尾不等以错误完成」、bypass-wait 的进出交接、Connect 先确认后登记（C15 / O7 随之提前）。第 11 轮（确认轮，turn 14）：A 类无，结论「可以作为实现基础」，收紧的表述已改入（design-compare.md §17） |
| 2026-11-10 | 用户第二次答复：Q16 失败表不设上限（随机 key 在业务前侧拒绝）、定期重建、只在 worker 不存在时查表；Q28 接受，卡死日志要带接口分类；Q30 接受；Q11 先实现 worker3、移除 worker2，是否取代 worker 待人工复审。已改入 design.md / test-design.md（活动标签、去掉预算、重建），记录见 design-compare.md §18（改动前快照 `archive/design-20261110-before-final-answers.md`）。**§19 已无待确认项** |
| 2026-11-10 | codex 第 12 轮（确认轮，turn 15，评审上一行的三处改动）：A 类无，结论「可以作为实现基础」；补齐两处并已改入——失败表删空即释放旧 map（清扫只在表非空时运行，覆盖不到删到零的路径）、活动标签的访问契约（`Activity()` 不加锁不阻塞、出 `w.mu` 后读、任务包装先处理 `err != nil` 再登记）；test-design 去掉对已移除的 worker2 的验收要求，基准用移除前保存的基线（design-compare.md §19） |
| 2026-11-10 | **用户授权开始开发**（「开始开发吧」）。开发前发现仓库有新提交 `0ac987a`（锁 TTL 默认 8h、续锁周期 2h）与新文件 `compare.md`（§4 W1–W5 是留给 worker3 的待办）：已同步进 design.md（§19 末尾的表）——W2 采纳「bypass 计为活跃」（访问位改为原子量）、W5 更新 TTL 估算、W4 记入 open-issues.md O15；改动前快照 `archive/design-20261110-before-development.md` |

## 开发进度

分工：codex 写代码，Claude 评审。实现任务用新的 codex 会话；设计评审仍用 `cx-20261105-220557-36ik4u`。

| 步骤 | 内容 | codex 任务 | 状态 |
|------|------|------------|------|
| A | `core`、`concurrenthashmap` 注释、`dispatcher`、`middleware/server`、`provider` 注释；各处 mock 机械更新（design.md §13） | `cx-20261110-203947-rq15w0` | **完成并通过评审**（2026-11-10，未提交） |
| B | `standards/worker3`：mailbox → 生命周期 → 失败表 → manager → 指标；测试按 test-design.md | `cx-20261110-210111-h1ppp2`（`--sandbox workspace-write`：无沙箱模式的启动被权限分类器拦下） | **完成并通过评审**（2026-11-11，未提交） |
| C | `tests/integration` 切换验证、基准（先保存 worker2 基线）；移除 `standards/worker2`；三份 README 改写；稳定设计迁入 `standards/worker3/README.md`（含 open-issues.md O10） | Claude 直接完成 | **完成**（2026-11-11，未提交） |
| D | worker3 是否取代 `standards/worker`：人工复审后由用户决定 | — | **等用户复审** |

评审中发现的问题与处理记在本节下方（每个步骤一小段），不写进 design.md。

### 步骤 A 的评审记录（2026-11-10）

- codex 的实现与 design.md §13 逐行对得上；`core`、`dispatcher`、`middleware`、`provider`、`standards/worker` 的 lint 与 `-race` 测试由评审者重跑通过；
  本地起 Redis + etcd 后，`tests/integration` 的 27 个用例在 v1 worker 上 `-race` 通过（184s）。
- 评审者直接改的两处（都在 `ManagedObject.BeginDestroy`，design.md §13 与 test-design §8 已同步）：
  1. HALTING 由「一个后台 goroutine 依次发送」改为**每条 stream 各一个发送 goroutine**：依次发送时，一条被对端流控卡住的 stream 会让排在它后面的 stream 一直收不到 HALTING，
     直到期限后被硬切断。
  2. 只有期限到达（`DeadlineExceeded`）才记 `halting_timeout` 与 Error 日志；ctx 被取消（Kill 取消 halting）不算超时。
- codex 的实现选择：活动标签是 `core.Activity{Kind, Name, Arg int32}`，`ManagedObject` 上三个原子量，`SetActivity(kind, name *string, arg)` 直接引用已有字符串（RPC 用 `&info.FullMethod`），
  基准 0 分配；关闭请求用 `reason + 1` 的 CAS；根 README §4.4 的 stream 承诺已按 design §6.5 收紧（open-issues.md O10 的一半）。
- 遗留到步骤 C：真实 gRPC 流控耗尽场景下 HALTING 发送的退出链（test-design §8 要求不能只用替身证明）；`concurrenthashmap` 的 lint 有一处与本次无关的既有告警（`keys_regression_test.go:28` G115）。
- v1 worker 不消费 `CloseRequested()`，`Requested` 在它的指标里仍落到 `force_kill`——按「v1 行为不改」保留。

### 步骤 B 的评审记录（2026-11-10 至 11-11）

- codex 一轮交付：实现约 1450 行、测试约 2850 行，覆盖率 98%，`-race -count=10 -cpu 1,4,8` 稳定，test-design §15 的 12 项变异全部检出，并包含真实 gRPC 流控场景的用例（步骤 A 遗留的那一条）。
  Claude 逐行对照 design.md 评审，结构与各条顺序规则一致。
- Claude 直接改的：
  1. `TryExecute` 不再 recover 任务的 panic（原实现转成 `ErrServerPanic` 返回，middleware 会把它当成「未执行」而回落到 `Dispatch` 再执行一次）。
  2. `objects_total` 的 `init_fail` / `backoff` 互斥。
  3. running 状态下只等 `notify`（空闲唤醒从约 693 ns 降到 660 ns）。
- codex 第 14 轮（实现评审，只读）：A1、B1–B4、C 全部核对成立并修复，见 design-compare.md §21。
- 用户 2026-11-11 的接口建议（Q31）：`CheckAndKickObjects` 的判断函数与 `IterateShard` 的回调带完整的 `ObjectKey`。已改 `provider`、`dispatcher`、`standards/worker`、`standards/worker3`、各 mock 与测试，新增用例。

### 步骤 C 的记录（2026-11-11）

- `tests/integration`：`HIVE_TEST_WORKER=worker3` 切换实现（默认仍是 `standards/worker`，是否取代由用户决定）；原有 27 个用例在两种实现上 `-race` 通过；
  新增 5 个只对 worker3 有意义的用例（`worker3_test.go`：RPC / Tick 主动关闭、带重试的关闭落到新实例、Init 退避、Kill 卡住的对象后恢复），worker3 上通过、v1 上跳过。
  本地的 Redis / etcd 是临时起的（127.0.0.1，数据在会话的 scratchpad）。
- 基准：findings.md P9。`standards/worker3/bench_test.go`（worker 层面）与 `tests/benchmark`（端到端，同一个环境变量切换）。
  **未达标的一项**：worker 层面「同一对象、64 个以上并发调用方」比 v1 慢约 25%（目标 15%）；端到端 RPC 基准中两者持平，原因与取舍写在 P9。Linux 目标机上尚未复测。
- `standards/worker2` 已移除（worker2 的基准基线先跑出并记入 P9；目录的压缩包留在会话的 scratchpad，不在仓库里）。
- 文档：`standards/worker3/README.md`（稳定的设计）、包注释 `doc.go`（用法）、根 README（组件表、目录结构、指标表、告警建议、文档地图、§4.7）、
  `standards/README.md`、`internal/README.md`（fifo / ticker 的使用方）、`tests/integration/README.md`、`tests/benchmark/README.md`。
- 没有做的：test-design §13 里的两条集成用例——「迁移期间 dispatcher 事件循环不被阻塞」「halting 期间持续的 RPC 不影响尾部 stream 消息」——只有包内的组件级用例
  （`TestMigrationScanOutsideLocksAndStopQueued`、`TestHaltingRPCFloodPreservesTail`），没有端到端版本。

## 待用户决定

1. **复审并决定 worker3 是否取代 `standards/worker`**（步骤 D）。目前两者并存，默认仍是 v1。
2. 是否提交：全部改动都在工作区，没有 commit。
3. `compare.md`（仓库根，未跟踪）§4 的 W1–W5 已在 worker3 中处理，见 design.md §19；该文件本身没有改动。

## 之后

worker 重构完成后：按 open-issues.md 逐项讨论遗留问题（O1–O15）。
