# worker3 设计（工作稿）

> 工作缓存文件，状态：**2026-11-10 由 Fable 5.2 接手评审并调整**（调整项与理由见 [design-compare.md](design-compare.md) §13，上一版快照在
> `archive/design-20261109.md`），codex 第 7–9 轮交叉评审的发现已并入（design-compare.md §14–§15）；同日按用户对 §19 的答复再次调整（Kill 不等在途 bypass、关闭标记改为进程内错误、
> `BeginDestroy` 不再同步发送 HALTING，design-compare.md §16），codex 第 10–11 轮的发现已并入、结论「可以作为实现基础」（design-compare.md §17）。用户随后答复了剩余各项（design-compare.md §18），
> **§19 已无待确认项；用户已于 2026-11-10 授权开始开发**（开发前对照仓库根 `compare.md` §4 的 W1–W5 做了一次同步，见 §19 末尾）。
> **2026-11-11：实现已完成**（`standards/worker3`，进度与评审记录见 progress.md）；稳定的设计已迁入 `standards/worker3/README.md`，本文保留为设计过程的记录，实现中的调整见 §19 末尾「实现中的调整」。实现完成后，稳定的系统设计迁入 `standards/worker3/README.md`，
> 用法写进代码注释（见 CLAUDE.md §2），本目录可删除。
>
> 事实与证据见 [findings.md](findings.md)（文中以 `B5`、`C1` 等编号引用）；测试设计见 [test-design.md](test-design.md)；
> 进度见 [progress.md](progress.md)。`design-codex.md` 是 codex 独立完成的另一份设计，历次评审记录在 `design-compare.md`。

---

## 0. 一页摘要

worker3 由两类执行者组成：

- **每个对象一个 worker goroutine**：只负责**执行**。Init、业务任务、`IterateShard` 任务（续锁）、tick、BeginDestroy、Destroy 全部在它上面串行发生。
- **一个 manager 事件循环**：只负责**决策与调度**。迁移、停机、tick 分片、淘汰、卡死探测、失败表清扫，都在这一个 goroutine 里串行处理，
  每个事件处理到底，彼此之间不需要任何同步。
- **通信是单向的**：调用方与 manager 只在 worker 的 mailbox 里入队或置标志；**worker 从不向 manager 发送消息，manager 也从不等待 worker**。
  Destroy 并发由一个信号量 channel 限制，不经过 manager。

二者之间、以及业务调用方与 worker 之间，**唯一的共享面是每个 worker 的 mailbox（一把互斥锁）**，外加 bypass 用的
`ScopedWaitGroup`。worker 的其余状态只属于它自己的 goroutine，manager 的状态只属于 manager 循环。

| 用户需求 | worker3 的回答 | 章节 |
|----------|----------------|------|
| 每个 worker 串行完成所有任务；控制面少而重要 | **一条队列**：业务任务与 `IterateShard` 任务（续锁）按 FIFO 排队，`QueueSize` 只限制业务任务；**三个标志**：kill / close / tick（只保留最新轮次），可合并、不占容量、不会丢。卡死不靠「控制队列满」推断，而由独立的**进度探测**给出：同一个步骤执行超过 `StuckThreshold` 即告警 | §4、§6 |
| 分段停止排空 stream | halting 开始即关闭 `Dispatch` 入口（RPC 直接得到可重试的 `ErrHalting`），只有 stream 尾部消息（`TryDispatch`）继续进入；有截止点 → 封口 → 排空已接收任务 → 才进入 Destroy | §4.1、§6.5 |
| worker 内部主动退出 | 包装结果的错误 `core.CloseObject(resultErr)`（`nil` 表示「成功并关闭」），只在进程内传递；RPC 由 middleware、Tick 由 ManagedObject 还原结果并登记关闭请求；worker 每次回调后查询 `CloseRequested()` | §7 |
| Init 退避 | 策略由业务提供：`Config.InitBackoff(key, failures, err) → ttl`；worker3 在一张独立的**失败表**里记录连续失败次数与到期时间，新建 worker 的准入查这张表，退避期内 `Dispatch` 直接返回 Init 的错误 | §8 |
| 限制 Destroy 并发 | 容量为 `DestroyConcurrency` 的信号量 channel，只限「正在 Destroy」的数量，长尾只占自己的名额 | §9 |
| Kill 无数据竞争 | 执行权在 mailbox 锁内交接：worker 被业务代码拖住（回调中，或在等在途 bypass）就由 Kill 调用方「窃取」并销毁，否则投递 kill 标志由 worker 自己完成；Kill 不被任何任务行为阻塞 | §10 |
| Destroy 的 error/panic 只记日志 | 保持该设计；修正注释、补齐日志、ManagedObject.Destroy 各步骤独立保护 | §6.5、§13 |
| bypass / halting 竞争；ScopedWaitGroup | halting 开始即关闭 bypass 准入，正常 Destroy 前等在途 bypass 结束（Kill 不等）；bypass 路径不再读取 `ManagedObject.halting`；ScopedWaitGroup 的 bug 已在 `c088e11` 修复，原样复用 | §11 |
| manager 串行处理 tick / destroy / refresh / evict / hashring update | 一个事件循环串行做出 tick、迁移、停机、淘汰、探测的决策；续锁仍由 dispatcher 调度，经 `IterateShard` 投进普通队列（§12.8）；Destroy 的并发由信号量限制（§9） | §12 |
| 利用串行假设消除锁、优雅简单 | 全部同步原语见 §3.3：每 worker 一把 mailbox 锁 + 一个 ScopedWaitGroup；manager 两个原子量、一把失败表的锁、三个 channel；ManagedObject 一把只为 Kill 存在的小锁 | §3 |
| 借鉴 worker2 | 复用 `internal/fifo` 变长队列、「封口 + 恰好一次」契约、按身份摘除、Destroy 后才摘除、准入屏障复查 | §17 |

---

## 1. 背景与目标

### 1.1 v1 的根因

findings 中的缺陷大多不是孤立的 bug，而是同一组设计选择的后果：

1. **决策分散在多个并发执行者里**：tick goroutine、淘汰 goroutine、dispatcher 事件循环、Kill 调用方都直接操作 worker（B9）。
   为了让它们共存，v1 需要 `kickWait` 的 recover、`destroyClaimed` 的 CAS、三轮重试与 verify 轮询。
2. **控制消息可以丢**：kick 与 tick 共用容量 16 的 channel，满了就丢（B1、探针 P2）。为了弥补，上层又要重试和轮询。
3. **没有「封口」概念**：队列永不关闭，worker 退出与新任务入队之间靠 map 删除顺序维持，Init 失败路径出现可重试的 `ErrObjectMoved`
   （B4、P6），halting 无法截止（B2、P3）。
4. **Kill 没有执行权交接**：调用方直接在 worker 的状态上执行 Destroy（B6、P4b）。
5. **等待的对象不对**：`batchClose` 等的是「开始 halting」，不是「Destroy 完成」（B5、P1）。

worker3 针对的是这五点，而不是逐个打补丁。

### 1.2 设计目标

- **G1 串行**：同一对象除 bypass 外的所有回调互不重叠；Kill 窃取是唯一的、显式的例外（§10）。
- **G2 不丢**：入队返回 nil 的任务恰好被调用一次（执行，或以错误完成）；关闭与 kill 请求不会丢失。
- **G3 不重叠**：同一 key 的新实例只能在旧实例 Destroy 返回（锁已释放）之后在本节点创建。
- **G4 有界**：halting 有截止点；Destroy 并发有硬上限且不被长尾拖住；停机（`WaitStop`）按进度等待并有停滞上限。
- **G5 简单**：状态归属清晰，同步原语最少；读代码时每个字段只需要回答「谁拥有它」。
- **G6 可替换**：仍实现 `provider.WorkerManagerI`，与 v1 可以并存比较（是否取代 v1 由人工复审后决定；worker2 随 worker3 落地移除，§19 Q11）。

### 1.3 非目标

- 不解决 Init 无法取消的问题（C11）与 stream 层的其他问题；它们记录在 [open-issues.md](open-issues.md)。其中 HALTING 同步发送阻塞 BeginDestroy（C9）
  与旧 stream token（C10）因为与本次重构直接相关，已提前纳入（§13）。
- 不改变 stream 的投递方式：队列满时 `Handle` 被丢弃（C8）仍然存在，列为已知限制。
- 不保证业务状态在 Kill 下无竞争（B6 最后一条）。
- 不做锁丢失检测（review-1103 P4）；但 §7 的「关闭请求」接口为它预留了落点（open-issues.md O6）。

---

## 2. 需求到设计的对照

| # | 需求 | 验证结论（findings） | 设计 |
|---|------|----------------------|------|
| R1 | 所有任务串行；控制面少而重要，阻塞即故障（2026-11-09：控制面全部改为标志位，tick 也是标志；`IterateShard` 走普通队列且不因满被拒） | B1 ⚠️ | §4、§6；故障判定见 §4.7 |
| R2 | 分段停止排空 stream；RPC 可以在服务端直接报错、由客户端重试 | B2 ✅（有饿死缺陷） | §4.1、§6.5 |
| R3 | 处理 rpc/tick 后主动退出；Tick 返回 error | B3 ✅ | §7 |
| R4 | Init 失败后一段时间内不再 Init；策略（是否退避、多久）由业务根据连续失败次数决定（2026-11-06） | B4 ✅ | §8 |
| R5 | 只限制「正在 Destroy」的数量，长尾不阻塞 | B5 ✅（P1：并发峰值 20） | §9 |
| R6 | Kill 无内部状态竞争（假设被 Kill 的对象卡在业务逻辑中且不会在 Kill 过程中醒来） | B6 ✅（P4b） | §10 |
| R7 | Destroy 的 error/panic 只记日志；改注释 | B7 ✅ | §6.5、§13 |
| R8 | bypass/halting 竞争；ScopedWaitGroup bug | B8 ⚠️（竞争属实；SWG 已修复） | §11 |
| R9 | manager 串行处理管理事件 | B9 ✅ | §12 |
| R10 | 用串行假设消除锁 | — | §3.3 |
| R11 | 借鉴 worker2 | B11 | §17 |

---

## 3. 总体架构

### 3.1 执行者与状态归属

```
   RPC / stream / dispatcher / ops callers
     |  Dispatch, TryDispatch, TryExecute,        CheckAndKickObjects, Stop
     |  IterateShard, Tick, Kick, Kill,                   |
     |  Exist, Count                                      v
     |                                   +--------------------------------+
     |                                   | manager loop (1 goroutine)     |
     |                                   |  inbox : migrate | stop        |
     |                                   |  timers: tick shard, probe     |
     |                                   |          shard, evict, sweep   |
     |                                   +--------------------------------+
     |                                      | flags (close / tick), probe
     |  (direct, never via manager)         | via mailbox
     v                                      v
   +----------------------------------------------------------------------+
   | worker (1 goroutine per object)                                      |
   |   mailbox (mu): queue | intake | flags | exec | state                |
   |   bypass (ScopedWaitGroup): admits TryExecute                        |
   |   private: managed object, close reason, halting ctx                 |
   +----------------------------------------------------------------------+
        |  acquire / release                       no arrow back to the manager:
        v                                          workers never send to it
   destroySem (chan, cap DestroyConcurrency)

   failure table (mu): key -> {failures, until, err}
        read on admission of an absent key, written by a worker whose Init failed
```

| 状态 | 拥有者 | 同步方式 |
|------|--------|----------|
| worker 私有：`mo`、关闭原因、halting ctx/deadline | worker goroutine（Kill 窃取后归窃取者） | 无需同步；窃取交接经 mailbox 锁建立 happens-before（§10） |
| mailbox：队列、`biz` 计数、入口级别、标志、`exec` / `execSeq`、`state`、`parked`、淘汰与探测用的记录 | 共享 | `w.mu` |
| 访问位 `active` | 共享 | 原子量（bypass 调用方不取 `w.mu`，§12.6） |
| bypass 准入 | 共享 | `ScopedWaitGroup`（自带锁） |
| manager 私有：tick 轮次、停机进度 | manager 循环 | 无需同步 |
| worker 表 | 共享 | `ConcurrentHashMap` 的桶锁（复用 `algo/container/concurrenthashmap`） |
| 准入屏障 `closed`、存活计数 `live` | 共享 | 原子量 |
| 失败表（§8） | 共享 | 一把互斥锁（只在冷路径上取） |
| Destroy 名额 | 共享 | 信号量 channel `destroySem` |

### 3.2 通信方式

| 方向 | 方式 | 等待 |
|------|------|------|
| 调用方 → worker（Dispatch / TryDispatch / IterateShard / TryExecute 的收尾） | 在 `w.mu` 内入队或置标志；worker 正停泊（`parked`）时才非阻塞地向 `notify`（cap 1）发唤醒 | 不等待 worker |
| 调用方 → worker（Kick / Kill / Tick） | 同上，直接置 close / kill / tick 标志，不经过 manager | 不等待 manager 或 worker（只可能短暂等待桶锁与 mailbox 锁）；标志不会丢 |
| manager → worker | 同上（close、tick），外加在 `w.mu` 内读取进度（探测、淘汰） | 不等待 worker |
| 调用方 → manager | `inbox`（只有 `migrate` / `stop`） | `CheckAndKickObjects`、`Stop` 等扫描（关闭登记）完成 |
| **worker → manager** | **无** | — |
| worker ↔ worker | `destroySem` | 等名额时同时等 kill |

**manager 从不等待 worker，worker 也从不等待 manager**：manager 对 worker 只做「持 `w.mu` 片刻读写几个字段」；worker 的收尾（排空、等名额、Destroy、摘除）
不需要 manager 参与。因此不存在「消息来自前一代还是后一代 worker」「消息丢失或未被处理」「发送后 worker 卡死、manager 一直记账」这几类边界，
manager 也不必活到所有 worker 结束（§12.9）。

### 3.3 全部同步原语

| 原语 | 数量 | 用途 |
|------|------|------|
| `ConcurrentHashMap` 桶锁 | HashMax（复用现有结构） | worker 表 |
| `worker.mu` | 每 worker 1 把 | mailbox |
| `worker.bizHint`（`atomic.Int32`） | 每 worker 1 个 | 业务任务数的**提示**，在 `w.mu` 内写、无锁读：队列已满时 `Dispatch` 不抢锁直接失败（§4.6，探针 P8）；正确性仍由锁内检查保证 |
| `worker.active`（`atomic.Bool`） | 每 worker 1 个 | 淘汰用的访问位：worker 取出 / 完成业务条目时、bypass 准入与返回时置位（先读后写，已为真时不写），淘汰扫描清除（§12.6） |
| `syncx.ScopedWaitGroup` | 每 worker 1 个 | bypass 准入与排空 |
| `Manager.closed`（`atomic.Bool`） | 1 | 停机准入屏障，热路径读取 |
| `Manager.live`（`atomic.Int64`） | 1 | `Count()` 与停机进度 |
| 失败表的互斥锁 + 长度提示（`atomic.Int32`） | 1 | Init 失败记录（§8）；表为空时所有路径都不取这把锁 |
| `Manager.destroySem`（`chan struct{}`） | 1 | Destroy 并发上限（§9） |
| `Manager.done` / `Manager.allDone`（`chan struct{}`） | 各 1 | 停机扫描完成 / 停机后 `live` 归零（§12.3） |
| `ManagedObject.mu`（dispatcher 包） | 每对象 1 把 | 只保护 stream 列表与 `destroyed`——Kill 窃取会从 worker goroutine 之外触及它们（§10.2） |
| `ManagedObject` 的关闭请求（原子量，dispatcher 包） | 每对象 1 个 | bypass 调用方会跨 goroutine 写它（§7.2） |
| `ManagedObject` 的活动标签（几个原子量，dispatcher 包） | 每对象 1 组 | 仅用于诊断：任务包装在 worker goroutine 上写，manager 的探测与 `WaitStop` 读（§4.7） |

锁顺序只有两条边，且都从桶锁出发：**桶锁 → `w.mu`**、**桶锁 → 失败表的锁**。`w.mu` 与失败表的锁都是叶子：持有它们时不取任何别的锁、不访问 map、不调用回调
（需要先看 mailbox 再改失败表的地方，如 §8.3 的撤销，都是在 `w.mu` 内做出决定、出锁后再取表锁）。
`ScopedWaitGroup` 内部的锁与 `ManagedObject.mu` 是独立的叶子锁，从不与前面几把锁嵌套：worker 调用 `bypass.Begin / End / Wait` 与 `ManagedObject` 的方法时都不持有 `w.mu`
（唯一在 `w.mu` 内调用的 `CloseRequested()` 是一次原子读；`Activity()` 在出锁之后才调用，§4.7）。
worker2 每个 worker 有 8 个原子量 + 锁 + gate（§17）。`ManagedObject` 的其余字段只在 worker goroutine 内读写（bypass 不再读 `halting`，§11）。

---

## 4. mailbox

mailbox 是 worker 与外界的唯一接口。所有字段由 `w.mu` 保护，临界区内只做 O(1) 的队列与字段操作，**从不执行用户代码、不访问 map、不阻塞**。

```
 mailbox (w.mu)
   queue  : fifo of entries {task, kind = business | maintenance}    <- the only queue
            biz    = number of business entries (QueueSize applies to biz only)
   intake : open -> closing (halting) -> sealed(err)                 <- who may still enqueue
   flags  : kill | close(reason) | tick(latest round)                <- coalescing, never full
   exec   : idle | stealable | pinned | stolen ;  execSeq           <- what the goroutine is doing
   state  : init | running | halting | sealing | bypass-wait | await-permit | destroying | done
   parked : the goroutine is blocked waiting for notify
   active : (atomic, outside w.mu) business work -- a queue entry or a bypass call -- since the last eviction scan
```

### 4.1 队列与入口

- 内容：业务任务（`Dispatch` / `TryDispatch`）与 `IterateShard` 任务（维护条目，目前只有 dispatcher 的续锁），**同一个 FIFO**。
- 结构：`internal/fifo.Queue`，首次入队才分配，倍增扩容，排空时释放超过 retain（64）的数组。fifo 自身的上限设为一个很大的值，
  `QueueSize` 由 worker3 用 `biz` 计数执行。
- **`QueueSize` 只限制业务任务**：`biz ≥ QueueSize` 时 `Dispatch` / `TryDispatch` 返回 `ErrObjectBusy`。`IterateShard` 任务**不计入、不因满被拒**
  （用户 2026-11-09）：续锁不能因为业务积压而丢失，而变长队列正适合承载这几个额外条目。
  它的数量由调用频率决定——续锁每个对象每 `HoldFlagExpire/4`（默认 2h）一个，即使 worker 卡住一整天也只多出 12 个；
  `IterateShard` 的注释写明它只用于低频维护任务。
- 条目带一个 `kind`：只有业务条目计入 `biz`、置访问位（续锁不算访问，修正 C5）。

**入口分两级关闭**（2026-11-10）。三个入队入口对应两类调用方：`Dispatch` 承载 RPC、cast、新建 stream 连接——它们都能在客户端重试（R2）；
`TryDispatch` 承载已建立 stream 的消息与 Disconnect——它们没有重试，正是 halting 窗口要保护的对象。

| 入口级别 | 对应阶段 | `Dispatch` | `TryDispatch` | `IterateShard` 的 dispatch |
|----------|----------|------------|---------------|----------------------------|
| open | init、running | 入队 | 入队 | 入队 |
| closing | halting | **`ErrHalting`，不入队** | 入队 | 入队 |
| sealed(err) | sealing 及之后；Init 失败；被 Kill | 封口时登记的错误 | `ErrObjectNotExist` | `ErrObjectNotExist` |

上一版让 halting 中的队列对 `Dispatch` 保持开放，新 RPC 入队后才被 `WrapTaskWithHaltingCheck` 转成 `ErrHalting`（v1 的做法）。问题是这些注定失败的 RPC
与 stream 尾部消息**争用同一个 `QueueSize`**：RPC 流量大的对象在 halting 中队列被填满，尾部消息拿到 `ErrObjectBusy` 被丢弃（C8）——正好破坏 halting 要保证的东西。
在入口直接拒绝更快（不排队、不占容量），cast 也不会再出现「已应答 `ErrCast`、随后在 halting 中被静默丢弃」的情况（客户端拿到可重试的 `ErrHalting`）。
halting 开始**之前**已经入队的 RPC 仍由 `WrapTaskWithHaltingCheck` 处理，这一点不变。

### 4.2 标志

| 标志 | 置位方 | 语义 |
|------|--------|------|
| `kill` | Kill | 置位即生效 |
| `close(reason)` | Kick、迁移 / 停机 / 淘汰扫描、bypass 的关闭请求、`Dispatcher.Destroy` | 先到的原因生效 |
| `tick(round)` | manager 的 tick 分片、公开的 `Tick` | 只保留最新轮次；`nowMilli` 在执行时读取 |

- 标志可合并、不占容量、不会丢：重复置位没有意义，合并语义天然满足「不丢、不堆积」，置位方不需要任何「是否已发送」的记账与重试。
- tick 是标志（用户 2026-11-09）：允许遗漏中间轮次，只执行最新的一次。tick **不因队列满被丢弃**（tick 往往承担定期存盘，恰恰是过载时最不该丢的），
  也不占用 `QueueSize`；代价是 tick 与业务任务之间不保持 FIFO 顺序，业务不应依赖这个顺序。
- **置位方在 `w.mu` 内按 `state` 过滤**：`tick` 只在 running 登记；`close` 只在 init / running 登记（init 中登记的在 Init 成功后生效）；
  对象进入关闭（halting 及之后）时两者直接丢弃、不唤醒；`kill` 在 destroying 之前都登记。
  所以关闭中的 worker 不会被这些无关事件唤醒；但收到的 `notify` 仍可能是更早留下的陈旧唤醒，只作复查（§4.4）。
- 淘汰不需要单独的「建议」标志：manager 在 `w.mu` 内确认对象此刻空闲后直接置 `close(IdleKick)`（§12.6）。

### 4.3 封口与「恰好一次」

封口在 `w.mu` 内完成，之后的入队立即返回封口时登记的错误，**task 不会被调用**。标志不是任务，不涉及「恰好一次」。

> **恰好一次论证**：入队成功的条目在任一时刻恰好处于以下之一：(a) 在队列中；(b) 已被唯一的执行者取出、正在或即将被调用；
> (c) 已被调用。由此：(1) 正常路径每次在 `w.mu` 内只取一项，取出的那一项由取出者立即调用；(2) 每一条退出路径（Init 失败、kill、正常收尾）
> 都先在 `w.mu` 内封口、再把剩余条目一次取到局部列表，交给**唯一的**一个执行者逐个以错误完成——Init 失败时是即将退出的 worker 自己，kill 时是专门为这份列表
> 起的一个 goroutine（见下）；列表一经取出就只属于它，不会随别的执行者一起消失；(3) 封口后不可能再有入队成功；(4) 被窃取时，worker 手里只有那一项正在执行的条目
> （它已被调用），其余条目仍在队列中，由窃取者封口后取走。
> 因此入队返回 nil 的条目恰好被调用一次；返回错误的条目从不被调用。三个入口（`Dispatch`、`TryDispatch`、`IterateShard`）走同一个队列，同样成立。
> 入口从 open 降到 closing 只是让 `Dispatch` 提前得到错误，不改变上面的归属。

这条论证不依赖 map 的删除顺序，所以 `IterateShard` 的 dispatch 闭包即使被保存到回调之外（C4），也只会拿到错误而不会丢任务。

**生命周期的收尾不等「以错误完成」**。以错误调用 task 仍然是在执行用户提供的闭包，它可能阻塞（例如在错误分支里向没有人接收的 channel 发送）。
所以每条退出路径都先把自己的生命周期步骤做完，或者让二者互不相干：Init 失败的 worker **先摘除自己、后**逐个完成排队条目（§8.1）；
kill 路径把取出的列表交给一个单独的 goroutine，自己立即继续 Destroy（§10.2）。一个在错误分支里阻塞的回调只会拖住同一份列表里排在它后面的错误完成，
拖不住摘除、Destroy，也拖不住 Kill 的返回。相应地，`core.Task` 的注释写明：以 `err != nil` 被调用时必须立即返回。

### 4.4 唤醒

worker 在任何包含 `notify` 的阻塞等待之前，在**同一个** `w.mu` 临界区里先检查「是否已有事可做」（队列、标志），没有才置 `parked = true` 再出锁等待。
生产者（入队或置标志）在同一把锁内看到 `parked` 才清掉它，并在出锁后非阻塞地向 `notify`（容量 1）发一次信号；worker 忙时不发。
`notify` 满说明已有一次未消费的唤醒，因此不会丢唤醒。

**`notify` 只表示「回来重新检查」，从不代表任何具体事件**：它可能是陈旧的——生产者清掉 `parked` 后、发送之前，worker 可能已经被别的
channel（`done`、期限、名额）唤醒并离开；或者 `notify` 与其他 channel 同时就绪而 `select` 选了后者。所以每次等待返回后，worker 都回到 `w.mu` 内复查
真实的标志与队列（并清掉自己留下的 `parked`），再决定下一步；需要继续等待时重新按上面的规则置 `parked`。
worker 忙时生产者不触碰 channel，热路径上每个任务的 channel 操作从「每次入队一次」降为「每次唤醒一次」（探针 P8）。

### 4.5 取下一项的顺序

worker 每次只取**一项**（取完立即释放锁再执行），按以下优先级：

```
kill  >  close  >  tick  >  queue entry (business | maintenance)
```

外加一条交替规则：**刚执行完一次 tick、且队列非空时，下一项先取一个队列条目**（kill / close 仍然优先）。
否则当 Tick 的执行时间超过 tick 周期时，每次回调返回时下一轮 tick 都已置位，队列（包括续锁）会被永久饿死，而没有任何回调卡住。
kill / close 是一次性的状态迁移，不会反复出现，不需要这条规则；队列里的条目也挡不住标志。

### 4.6 热路径开销（探针 P8）

- **每个任务一次 mailbox 加锁**：回调返回后，在同一个临界区里依次检查 `exec == stolen`、查询 `mo.CloseRequested()`（一次原子读，§7.2）、
  取下一项并置 `exec = stealable`。
- **满时无锁快速失败**：`Dispatch` / `TryDispatch` 先读 `bizHint`，已满就直接返回 `ErrObjectBusy`，不与消费者抢锁。
  入口离开 open（进入 halting、封口、Init 失败、被 Kill）时把 `bizHint` 置为专用值 `-1`，之后不再更新：否则「队列恰好满时关闭」会让关闭后的请求拿到
  `ErrObjectBusy`，而不是约定的 `ErrHalting` / `ErrObjectNotExist`。快速路径只在提示值 `≥ QueueSize` 时失败，`-1` 一律进入锁内读取终态。
  微基准中，过载（队列满后紧密重试）时朴素实现比 v1 的 channel 慢 3–5 倍，加上这一条与上一条后与 channel 持平（8 个生产者）到 1.7 倍（64 个生产者）。
- **只在停泊时 notify**（§4.4）。
- **不拼接字符串**：worker 表的 key 是 `(namespace, objectKey)` 结构体（实现 `concurrenthashmap.Key`，`Hash` 用 xxhash 依次吃进两段，不分配），
  而不是 v1 每次 `Dispatch` 都拼一遍的 `ns + ":" + objectKey`。这同时消除了 C18 的歧义：不同对象在派发路径上不可能撞 key。
  管理入口仍然用字符串：`Kick(keys []string)` 收到的 `WorkerKey` 按**第一个** `:` 切分（`Dispatcher.Destroy` 也经它）。所以 Namespace 不得含 `:`，
  否则 `Destroy("a:b", "c")` 会被切成 `("a", "b:c")` 而关掉另一个对象。worker3 在**新建**时校验一次（`admit` 返回 `InvalidArgument`，§8.3）：
  含 `:` 的 Namespace 永远建不出 worker，查找自然落空，派发热路径上不需要检查。
- **热路径不读时钟**：淘汰用访问位（§12.6），探测用计数（§4.7）。
- 结果（P8，darwin/arm64）：RPC 形态（调用方等回复）与 v1 差距 ≤ 15%；多对象随机投递持平或更快；空闲唤醒相同；
  空闲对象堆内存约 320 B（v1 每对象预分配 1024 槽的 channel，约 10 KB）。上线前在 Linux 目标机上按 test-design §14 复测。

### 4.7 执行标记与卡死探测

`exec` 记录 worker goroutine 此刻在做什么，只由 worker 自己（以及窃取者）在 `w.mu` 内改写：

| `exec` | 含义 | Kill 的做法（§10） |
|--------|------|--------------------|
| `idle` | 在两项之间，或停泊等待（`notify`、halting 的 `done` / 期限、Destroy 名额） | 置 kill 标志并唤醒 |
| `stealable` | 正受业务代码支配、**可以被 Kill 接手**：正在执行业务任务、`IterateShard` 任务或 tick，或者在等在途 bypass 返回 | 窃取 |
| `pinned` | 正在执行**不可接手**的生命周期步骤：Init、BeginDestroy、Destroy | 置 kill 标志（Destroy 中则忽略） |
| `stolen` | 执行权已被 Kill 取走 | 无事可做 |

worker 每次把 `exec` 从 `idle` 改成 `stealable` / `pinned`，或在连续两个任务之间，都把 `execSeq` 加一（计数，不读时钟，热路径没有额外开销）。

**卡死探测**（R1 的「控制面阻塞即故障」）。标志不占容量，所以「控制面满」不再是信号；真正的故障是 worker 长时间不回到循环——登记的 close / kill、
排队的任务都得不到处理。worker3 直接度量这件事：

- manager 按 `StuckThreshold` 为一轮分片扫描（§12.7）。对每个 worker 在 `w.mu` 内做一次**探测**：若 `exec` 是 `stealable` 或 `pinned`，就把 `execSeq`
  与上一次探测记下的值比较——不同则记下新的 `execSeq` 与**本次观察的时刻**；相同则说明**同一个步骤**从那个时刻一直执行到现在，
  持续时间达到 `StuckThreshold` 即判定为卡死。判定依据是两次观察之间实际经过的时间，而不是「跨过了两次探测」：分片事件在 channel 里缓冲，
  manager 被一次长扫描推迟后可能连续处理同一分片的两个事件，只数次数会把刚开始的回调误报成卡死。
  两个时间的取法都保证「只会晚报、不会早报」：观察时刻在记下新 `execSeq` 的那一刻、**在该 worker 的锁内**读时钟（不早于它真正被观察到的时间；只有正在执行步骤的
  worker 才需要这次读取）；用来比较的当前时间每个分片事件读一次（只会偏早）。两者都在 manager 上，不在热路径上。
- 判定为卡死时记 `hive_worker_stuck_total{kind}` 并打 Warn；同一个 `execSeq` 只计一次、此后每隔若干轮再打一条日志。
- **只告警，不处理**（用户 2026-11-10）：判断「是不是真的卡死、要不要 Kill」是人的工作，框架不自动 Kill。所以日志要让人一眼看出卡在**哪一类接口**上：
  key、`kind`、名称、已持续的时长。

`kind` 的来源分两层：

| `kind` | 含义 | 谁知道 |
|--------|------|--------|
| `init` / `begin_destroy` / `bypass_wait` / `destroy` | 生命周期步骤 | worker3 自己（`state`） |
| `tick` | 正在执行 Tick | worker3 自己：取出一项时在同一个临界区里记下它是 tick、维护条目还是业务条目 |
| `rpc` / `cast` | 正在执行一个 RPC / cast 的 handler，名称是方法全名 | 任务包装登记的**活动标签** |
| `stream` | 正在执行 stream 回调，名称是 `connect` / `handle`（带 api 号）/ `disconnect` | 同上 |
| `refresh` | 正在续锁 | 同上 |
| `task` / `maintenance` | 没有标签的业务条目（业务直接调用 `Dispatcher.Dispatch/Process` 投递的闭包）/ 没有标签的 `IterateShard` 条目 | worker3 自己 |

**活动标签**：worker3 看到的任务是不透明的闭包，分不清它是哪个 RPC 还是哪种 stream 回调；知道这件事的是构造任务的 middleware 与 dispatcher。
所以由它们在任务**开始执行时**往 `ManagedObject` 上登记一个标签（种类、名称、一个整数参数），结束时清除；worker3 通过 `ManagedObjectI.Activity()` 读取。
标签是几个原子量：登记与清除各是一两次原子写，不格式化、不分配（RPC 的名称直接引用 gRPC 给出的方法名）；只有探测判定卡死、以及 `WaitStop` 列出剩余对象时才读。
它只用于诊断，读到的组合允许不精确，任何逻辑都不依赖它。bypass 在调用方 goroutine 上执行，不登记标签。

访问契约：

- `Activity()` 是不加锁、不阻塞的读取，可被任意 goroutine 在任意时刻调用（包括 `Destroy` 之后）。
- 探测与 `WaitStop` 只在当前步骤是业务条目或维护条目时才读标签，其余 `kind` 用 worker 自己的分类；Init 期间 `w.mo` 还是 nil，不读。
  读的方式是在 `w.mu` 内取出 `w.mo` 的指针，**出锁之后**才调用 `Activity()`。
- 任务包装**先处理 `err != nil` 的早退**（Init 失败时任务以 nil 对象被调用），之后才登记，登记后立即 `defer` 清除——早退与 panic 两条路径都不会留下标签，
  也不会解引用 nil 对象。被窃取的任务事后清除的是旧 `ManagedObject` 上的标签，不影响新实例。

探测与 Tick 无关：阈值单独配置（默认 30s），`TickDuration = 0` 时照常工作，tick 周期很短时也不会把一次普通的慢回调误报成卡死。
它同时取代了两个分散的告警机制——上一版里 worker 每次 Destroy 前启动的 `DestroySlowThreshold` 定时器、bypass-wait 中每隔 `BeginDestroyTimeout` 的 Warn：
卡在 Init、BeginDestroy、在途 bypass、Destroy 中都由同一个探测以不同的 `kind` 报告。发现延迟通常在 1–2 个 `StuckThreshold` 之间；
manager 忙于一次长扫描、或分片事件因缓冲满被丢弃时会更晚，但不会更早。

探测覆盖不到两处，都另有信号：

- **停机扫描之后**：manager 已经退出（§12.3），此后才卡住的 BeginDestroy、等 bypass、Destroy 不再被探测。`WaitStop` 放弃等待时列出剩余对象的 key 与 `kind`。
- **窃取之后的收尾**：窃取者在 Kill 调用方的 goroutine 上执行 Destroy，此时 `exec == stolen`，不在探测范围内（`stolen` 必须保持为终态，
  否则被窃取的 worker 醒来后会越过退出检查）。Kill 调用本身不返回就是信号。

---

## 5. 投递契约

| 入口 | 去处 | init / running | 业务任务已满 | halting | 已封口（sealing 及之后） | 被 Kill | Init 失败（摘除前） | 退避期内 | key 不存在（或退避已到期） |
|------|------|----------------|--------------|---------|--------------------------|---------|---------------------|----------|----------------------------|
| `Dispatch` | 队列（业务） | 入队 | `ErrObjectBusy` | `ErrHalting` | `ErrHalting` | `ErrObjectMoved` | Init 的错误 | 失败表记录的 Init 错误 | 经 `admit` 新建 worker 后入队 |
| `TryDispatch` | 队列（业务） | 入队 | `ErrObjectBusy` | 入队 | `ErrObjectNotExist` | `ErrObjectNotExist` | `ErrObjectNotExist` | `ErrObjectNotExist` | `ErrObjectNotExist` |
| `IterateShard` 的 dispatch | 队列（维护） | 入队 | 入队（不计入 `QueueSize`） | 入队 | `ErrObjectNotExist` | `ErrObjectNotExist` | `ErrObjectNotExist` | —（表中的 key 没有 worker） | — |
| `TryExecute` | — | init：`ErrObjectNotExist`；running：立即在调用方执行 | — | `ErrObjectNotExist` | `ErrObjectNotExist` | `ErrObjectNotExist` | `ErrObjectNotExist` | `ErrObjectNotExist` | `ErrObjectNotExist` |

补充：

- `Stop` 开始后，`Dispatch` 一律返回 `ErrClosing`（与 v1 一致）；`TryDispatch` 不受影响，保证 halting 中 stream 尾部消息仍能入队。
- `TryDispatch` 把「已封口」视为「不存在」：stream 的 Disconnect 经 `TryProcess` 投递，只把 `ErrObjectNotExist` 当作正常终态（`stream_connector.go:103`）。
- `TryExecute` 返回 `ErrObjectNotExist` 时 middleware 回落到 `Dispatch`，所以 halting 中的 bypass 请求最终得到 `ErrHalting`。
- `Dispatch(nil)` 返回错误（编程错误），不入队。Namespace 含 `:` 的 key 在新建时返回 `InvalidArgument`（§4.6）。
- `err != nil` 时传给 task 的 `WrapObject` 可能为 nil（例如 Init 失败），task 必须先检查 err（与 v1 一致）。

**热路径**：`Dispatch` 先用 `Get`（桶读锁）找 worker，**在桶锁之外**入队；找不到才走 `admit`（§8.3，桶写锁）创建。
入队在桶锁之外是安全的：worker 总是先封口再从 map 摘除，拿到旧指针的入队只会得到封口错误（§4.3）。桶写锁只在创建与摘除时使用。

---

## 6. worker 生命周期

### 6.1 状态图

```
 created by Dispatch via admit (bucket write lock: re-check closed, consult the failure table, store, live++), then go run
        |
        v
      init ---- Init error --> record the failure (if a policy is set), seal(err), remove(self), live--, fail queued, exit
        |  ok
        v
     running  <--- queue entries (business, maintenance) and the tick flag
        |  close flag | CloseRequested() after a callback
        v
     halting       intake = closing (Dispatch -> ErrHalting); bypass.End(); done := BeginDestroy(ctx);
        |          run entries one by one (stream tail still enters via TryDispatch); tick dropped
        |  done closed or deadline (BeginDestroyTimeout)
        v
     sealing       seal(ErrHalting); run the entries already accepted
        |
        v
   bypass-wait     bypass.Wait()  (in-flight TryExecute calls return)
        |
        v
   await-permit    select { destroySem <- token | notify (re-check for kill) }
        |  token acquired
        v
    destroying     Destroy(reason); <-destroySem    (error / panic: logged only)
        |
        v
       done        remove(self); live--; exit

 kill flag (worker responsive), from init(ok) / running / halting / sealing / await-permit:
     seal(ErrObjectMoved), hand the queued entries to a goroutine that fails them,
     bypass.End (in-flight bypass calls are NOT awaited), Destroy(ForceKill) without a token, done
 kill steal (worker held up by business code: business task / maintenance task / tick / waiting for bypass):
     the Kill caller does the same on its own goroutine; the worker exits silently when it wakes (section 10)
```

### 6.2 各阶段的处理方式

| 阶段 | `Dispatch` | `TryDispatch` / `IterateShard` | tick 标志 | kill | close | bypass |
|------|------------|--------------------------------|-----------|------|-------|--------|
| init | 排队 | 排队 | 丢弃 | 记下，Init 后生效 | 记下，Init 后生效 | 拒绝 |
| running | 执行 | 执行 | 执行（优先于队列） | kill 路径 | → halting | 接纳 |
| halting | `ErrHalting` | 执行 | 丢弃 | kill 路径 | 丢弃 | 拒绝新的；在途继续 |
| sealing | `ErrHalting` | 入队被拒；已接收的执行 | 丢弃 | kill 路径（剩余条目以错误完成） | 丢弃 | 同上 |
| bypass-wait | `ErrHalting` | 被拒（队列已空） | 丢弃 | 窃取：Kill 调用方立即 Destroy(ForceKill)，不等在途 bypass | 丢弃 | 等在途结束 |
| await-permit | `ErrHalting` | 被拒 | 丢弃 | 放弃等待，Destroy(ForceKill)（未持名额，无需归还） | 丢弃 | 拒绝 |
| destroying | `ErrHalting` | 被拒 | 丢弃 | 忽略 | 丢弃 | 拒绝 |

「丢弃」由置位方在 `w.mu` 内完成，不唤醒 worker（§4.2）。

### 6.3 init

1. 调用工厂与 `mo.Init()`（`exec = pinned`）；工厂或 Init 的 panic 被 recover，按 `core.ErrServerPanic` 失败处理并记 `init_fail`（修正 B4 中 panic 不 drain 的问题）。
2. 成功：在 `w.mu` 内记下 `mo`、`state = running`、`exec = idle`，并读出此刻有没有 kill / close 标志；**出锁后**，没有标志才 `bypass.Begin()`
   （`mo` 先写、Begin 后调，建立 bypass 的 happens-before，同 v1；`w.mu` 与 `ScopedWaitGroup` 的锁不嵌套）。Init 期间已经登记了关闭的对象因此不开放 bypass。
   检查与 Begin 之间才到达的关闭请求只会让 bypass 短暂开放到 worker 处理该标志为止，无害：halting 与 kill 路径都会 `End`；
   期间准入的 bypass，正常关闭会等它返回，Kill 则不等（§10.2）。
   之后进入 running，第一次取下一项时就会看到 Init 期间到达的 close / kill（§4.5 的优先级保证它们先于任何队列条目被处理）。
   失败表非空时，删除这个 key 的记录（§8.3）。
3. 失败：见 §8。

worker3 信任 `ManagedObjectI` 的契约「Init 返回 nil ⇒ `Object()` 非 nil」，由 dispatcher 保证（§13，修正 B4 最后一条）。

### 6.4 running

```
 loop:
   lock
     if exec == stolen { unlock; return }             // Kill took over: touch nothing else
     exec = idle
     if mo.CloseRequested() and no close flag { close = Requested }      // one atomic read (7.2)
     if kill  { unlock; kill path }
     if close { unlock; closing pipeline (6.5) }
     next = the tick flag, unless a tick has just run and the queue is non-empty; otherwise the queue head
     if nothing to do { parked = true; unlock; <-notify; continue }
     exec = stealable; execSeq++
     if next is a business entry { biz--; active = true }
   unlock
   run next                                           // each callback recovers its own panic
   // back at the top: if the entry that just returned was a business entry, active = true again (12.6)
```

- 「检查是否被窃取 → 查询关闭请求 → 取下一项」在同一个临界区里，每个任务只加一次 mailbox 锁（§4.6）。被窃取的 worker 在看到 `stolen` 后立即返回，
  不再触碰 `mo` 的任何方法。
- 回调期间若同时到达了外部 close 标志，外部原因优先（如 `Migrating`，对业务的 `Destroy` 更有信息量）。
- 每个回调单独 recover panic；panic 不影响后续任务。回调不得调用 `runtime.Goexit`（§18）。

### 6.5 关闭流水线

关闭的来源：close 标志（Kick / 迁移 / 停机 / 淘汰 / `Dispatcher.Destroy` / bypass 的关闭请求）与回调后的 `CloseRequested()`（§7）。先到的原因生效。

**halting**

1. 在 `w.mu` 内置 `state = halting`、入口降为 closing（之后的 `Dispatch` 直接得到 `ErrHalting`，§4.1）；`bypass.End()`：新的 `TryExecute` 返回
   `ErrObjectNotExist`，middleware 回落到 `Dispatch` 并得到 `ErrHalting`。
2. 以 `now + BeginDestroyTimeout` 为期限调用 `done := mo.BeginDestroy(ctx)`（`exec = pinned`）；它 panic 或返回 nil channel 都视为已完成。
   `BeginDestroy` 按契约**立即返回**：dispatcher 的实现只在锁内取 stream 列表的快照，HALTING 的发送与对 `RecvDone` 的等待都在后台进行，
   `done` 在全部 `RecvDone` 或 ctx 结束时关闭——不取决于发送是否返回（§13；修正 C9，这一项从阶段二提前，理由见 open-issues.md O1）。
   被对端流控阻塞的发送最迟在该 stream 的 RPC 结束时返回；RPC 的结束由 `Destroy` 关闭 stream 触发。这条退出链要求 stream 在对 worker 可见之前已经完成
   CONNECTED 确认，所以 Connect 任务改为先确认、后登记（§13，open-issues.md O7）。
3. 逐项执行已在队列中的条目与陆续到达的 stream 尾部消息（tick 丢弃）。**每一项之前**都非阻塞地检查 `done` 与期限——不再「只要有任务就先跑任务」，
   修正 B2 的饿死（P3）。队列空时停泊在 `notify | done | 期限` 上。
4. `done` 关闭或期限到达 → sealing。

**sealing**

1. 在 `w.mu` 内以 `ErrHalting` 封口。此后 `TryDispatch` 与 `IterateShard` 的 dispatch 得到 `ErrObjectNotExist`。
2. 逐项执行已接收的条目（有限个：≤ QueueSize 个业务条目加少量维护条目），以 `err == nil` 执行——halting 之前入队的 RPC 由包装得到 `ErrHalting`，
   stream 尾部消息照常处理。worker 能承诺的是「**正常关闭时已经入队的 stream 消息都会被处理**」；根 README §4.4「发送成功即被处理」的说法比这更强
   （队列满时的丢弃 C8、期限后的丢弃都会打破它），随 worker3 落地一并收紧。尾部消息的**回复**能否送达客户端是 stream 层的问题（C16，open-issues.md）。
3. 正常 EOF 路径下，stream 的最后一个 Handle 在 `RecvDone` 之前入队（D8），所以「done → 封口 → 排空」不丢尾部消息；
   期限到达后的封口会让之后到达的 Handle 被丢弃（dispatcher 记 Warn）——与 v1 相同的显式限制。

**bypass-wait**

等 halting 开始前已准入的 bypass 全部返回。队列此时已经封口，bypass 内同步调用同一对象（`Process`）会立即得到错误，不会形成等待环。
`bypass.Wait()` 不监听 `notify`，所以进出这一步各有一次交接：

```
 lock; if kill { unlock; kill path }                    // a kill registered while exec was idle must not be slept through
       state = bypass-wait; exec = stealable; execSeq++
 unlock
 bypass.Wait()                                          // a Kill arriving from now on steals
 lock; if exec == stolen { unlock; return }             // checked before anything else
       exec = idle
 unlock                                                 // then await-permit, which checks kill again
```

检查 kill 与发布 `stealable` 在同一个临界区里：Kill 要么在此之前登记了标志（被这次检查看到），要么在此之后到达（看到 `stealable`，窃取）。
取得 Destroy 名额一定发生在第二个临界区之后，所以被窃取的 worker 手里不会有名额。

**正常关闭在这里等，Kill 不等**（用户 2026-11-10：Kill 是最后的兜底手段，不能被任务行为阻塞）。永不返回的 bypass 是业务缺陷：对象会停在这一步，
由卡死探测以 `kind = bypass_wait` 报告（§4.7）；此时 worker 与「卡在业务回调里」是同一种处境，Kill 可以接手（§10）。

**await-permit → destroying**

1. 按 §9 的循环等名额：每轮先在 `w.mu` 内检查 kill（有就走 kill 路径，未持令牌无需归还），没有才置 `parked` 并 `select`；
   `notify` 返回只表示重新检查（§4.4），不代表 kill。此时队列已封口、已排空，没有任务要执行。
2. 拿到令牌后**在 `w.mu` 内复查 kill** 并原子决定路径：已有 kill 就先归还令牌、走 kill 路径；否则置 `state = destroying`、`exec = pinned`（此后的 Kill 不再生效），
   出锁调用 `mo.Destroy(reason)`，返回后取回令牌（`<-destroySem`）。返回的 error 与 panic **只记日志**（带 key、reason），不改变后续流程——这是有意的设计（R7）：
   存盘失败的重试与兜底由业务在 `Destroy` 内部处理。

**done**

1. `LoadAndDeleteIf(key, x == w)`：按身份从 map 摘除（C3）。摘除发生在 Destroy **返回之后**，所以锁释放前同 key 的请求只会进入
   已封口的旧 worker 并得到 `ErrHalting`，不会触发 self-repair 重叠（D5、G3）。
2. `live--`；若已停机且 `live` 归零，关闭 `allDone`（§12.3）；goroutine 退出。整个收尾不向 manager 发送任何消息。

### 6.6 关于 Dispatch 在关闭中的行为

关闭中的 worker 一直留在 map 里直到 done。这段时间内同 key 的 `Dispatch` 拿到 `ErrHalting`（可重试），客户端带退避重试，
最终打到新实例。这比「提前摘除、允许本节点立即重建」慢一点，但它是 G3 的直接代价，也是 v1 正常路径已有的语义。
客户端的重试预算有限（默认 8 次、合计约 4.5s，findings C20），大批量关闭时名额排队可能超过它，见 §18。

---

## 7. 主动退出（R3）

### 7.1 关闭标记

「关闭本对象」由一个**包装结果的错误**表达（用户 2026-11-10 确认，取代上一版用 `errdetails.ErrorInfo` 编码的信封）：handler 或 Tick 把「调用方应该看到的结果」
包进去返回，框架在**同一个进程里**把它拆开——结果照常交给调用方，关闭请求登记到对象上。它是任务的返回值与「任务结束后要做的事」之间的载体，只在进程内传递，从不上线路。

| 函数 | 语义 |
|------|------|
| `CloseObject(result error) error` | 请求关闭当前对象；`result` 是调用方最终应该看到的结果，`nil` 表示「成功并关闭」 |
| `DecodeCloseObject(err error) (result error, ok bool)` | 用 `errors.As` 识别（支持 `%w` 包装）；是关闭标记时返回 `(result, true)`，否则返回 `(err, false)` |

规则：

- **还原**是唯一正式的读取方式：`DecodeCloseObject` 返回的 `result` 就是当初传入的那个值（同一个 error，`nil` 就是 `nil`）。
- **未还原时的降级表现**（标记被直接当作普通错误使用，例如业务在不经过 hive 拦截器的 handler 里返回它）由标记的三个方法决定：
  `Unwrap()` 返回 `result`，所以 `errors.Is(mark, core.ErrRetry)` 成立；`GRPCStatus()` 在 `result` 是 status 错误时返回它的 status，否则返回 nil；`Error()` 返回 `result` 的文本。
  于是 `result` 是 **status 错误**时，`status.Code`、`core.IsRetryableError` 与 gRPC 发给客户端的状态都与 `result` 一致；`result` 是其他错误时，gRPC 按它对普通错误的方式处理
  （context 错误经 `Unwrap` 仍被识别为 `Canceled` / `DeadlineExceeded`，其余为 `Unknown`）。
  `CloseObject(nil)` 本身是一个非 nil 的错误，gRPC 把它当作 `Unknown` 错误发出去，「成功」只有经过还原才能得到——这是有意保留的、显眼的误用信号。
- `CloseObject(CloseObject(x))` 等价于 `CloseObject(x)`，不会叠加。标记被 `%w` 再包一层时，还原出的结果是标记里的 `result`，外层附加的文字被丢弃。
- 标记**不**自动附带 `RetryInfo`：是否让客户端重试由业务决定（`result` 自带的保留）。
- Init 不能请求关闭自己：Init 结果中的标记由 dispatcher 的 `ManagedObject.Init` 还原（`result == nil` 时改为 `FailedPrecondition`），按普通 Init 失败处理。
- **经得起包装，经不起改写**：handler 与 hive 拦截器之间若有别的拦截器把错误**重新构造**成另一个错误（如 `status.Error(code, err.Error())`），标记就丢了——
  关闭请求被忽略，`CloseObject(nil)` 还会被当成一个普通错误返回给客户端。改写错误的拦截器必须放在 hive 拦截器的外层；写进 `CloseObject` 的注释。

典型用法：

- 「登出后下线」：`return resp, core.CloseObject(nil)` → 客户端收到成功响应，对象随后关闭。
- 「状态已损坏，重新加载」：`return nil, core.CloseObject(core.ErrRetry)` → 客户端重试，打到 Destroy 之后重建的新实例。
- 「对象该下线了」（Tick 中）：`return core.CloseObject(nil)`。

### 7.2 消费与传递

worker3 **不解析错误**，只认 `ManagedObjectI.CloseRequested()`（新增方法）。标记的识别留在 dispatcher / middleware，
生命周期留在 worker，二者用 ManagedObject 上的一个**关闭请求**衔接。它是一个原子量（先到先得）：普通路径上只有 worker goroutine 读写，
bypass 路径会从调用方 goroutine 写它；读取是一次原子读，所以 worker 可以在 mailbox 临界区里查询而不引入新的锁嵌套（§3.3）。

```
 RPC handler returns (resp, CloseObject(x))   /   user Tick returns CloseObject(x)
          |
          v   (same worker goroutine)
 middleware task wrapper / ManagedObject.Tick:
     DecodeCloseObject -> mo.RequestClose(core.Requested); result = x
          |
          v   (same worker goroutine, right after the callback)
 worker: if reason, ok := mo.CloseRequested(); ok { start closing(reason) }
```

| 路径 | 谁还原 | 说明 |
|------|--------|------|
| 普通 RPC、cast | middleware 的 task 包装（在 worker goroutine 中） | 先 `RequestClose`，再写还原后的结果（`x == nil` 时返回原 resp 与 nil）；调用方可能已超时，关闭请求仍生效 |
| bypass RPC | middleware 在调用方 goroutine | 同样 `mo.RequestClose(Requested)`；worker3 的 `TryExecute` 在 bypass 返回后、仍在调用方 goroutine 中查询 `CloseRequested()`，若已请求就给**准入这次 bypass 的那个 worker** 置 close 标志——请求绑定对象实例，不会经按 key 的 Kick 误关同 key 的下一代实例。这段收尾放在 `TryExecute` 的 defer 中、仍在 bypass 计数之内，bypass panic 时同样执行 |
| Tick | `ManagedObject.Tick` | 用户 Tick 返回关闭标记 → `RequestClose(Requested)`；标记里的 `result` 与其他非 nil 错误记 Warn |
| Init | dispatcher 的 `ManagedObject.Init` | 只还原、不执行（Init 不能请求关闭自己）；退避由配置的策略决定（§8.2），worker3 不解析任何错误 |
| stream Handle | 不支持 | `ObjectStreamHandler.Handle` 无返回值（用户需求只涉及 rpc/tick） |

`core.CloseReason` 新增 `Requested`，业务的 `Destroy` 可以据此区分「主动请求的关闭」。

worker 在 running 阶段**每个回调之后**都查询一次 `CloseRequested()`（包括 `IterateShard` 任务与 tick），因此关闭在下一次业务执行之前生效，是确定性的，
不依赖 manager 往返。这个接口也是将来「锁丢失 → 关闭」（review-1103 P4）的落点：续锁任务发现锁丢失时 `RequestClose` 即可。

### 7.3 出口还原

- `ObjectDispatcherUnaryInterceptor` 的**所有**返回路径都还原结果，包括非委托方法与没有 routeKey 的直接调用：handler 返回 `(resp, CloseObject(nil))` 时，
  不还原的话 gRPC 看到的是一个非 nil 错误。这些路径上没有对象可关，只还原结果、不执行关闭。
- Init 结果中的标记在 `ManagedObject.Init` 内还原，不会经 `Dispatch` / `Connect` 流出。
- 标记过不了序列化：下游服务的关闭请求不可能出现在本服务 handler 收到的错误里，所以没有跨服务的级联关闭，也没有混合版本部署时的泄漏问题
  （这两点是上一版信封方案需要专门防护的）。

### 7.4 限制

- 关闭在**本次回调返回之后**生效，本次的结果照常返回；stream `Handle` 无法请求关闭。
- bypass 与 worker 并发执行，所以 bypass 请求的关闭生效之前，worker 上可能已经开始执行别的任务；关闭只保证绑定在准入它的那个实例上。

---

## 8. Init 失败与退避（R4）

### 8.1 普通失败

在 `w.mu` 内一次完成：封口（登记 Init 的错误，之后的 `Dispatch` 返回它；`TryDispatch` 与 `IterateShard` 得到 `ErrObjectNotExist`）、
`state = done`、取走排队条目；出锁后**先**按身份摘除自己、`live--`，**再**以 Init 的错误逐个完成取走的条目，然后退出。
封口的临界区里顺便记下此刻有没有登记 close / kill：有的话，出锁后、摘除前删除失败表中该 key 的记录（§8.3）。

先摘除后回调，是因为排队条目是用户的闭包，以错误调用它们时可能阻塞（§4.3）：若顺序反过来，一个卡在错误分支里的回调会让这个已经封口的 worker 永远留在 map 里，
之后所有请求都拿到同一个 Init 错误、再也不会重新 Init，而且连 Kill 都帮不上忙（worker 已是终态）。

- 封口之后、摘除之前到达的 `Dispatch` 直接拿到**同一个 Init 错误**，不再是可重试的 `ErrObjectMoved`（修正 P6 的放大）。
- 摘除之后的下一个请求新建 worker 再 Init（除非处于退避期，§8.3）。排队等待的请求共享同一次 Init（单飞）。
- 路由类错误（`ErrWrongNode` / `ErrWrongFlag` / `ErrRetry`）永远按普通失败处理，不咨询退避策略：它们表示归属还没落定，客户端的快速重试正是等待归属的方式。

### 8.2 退避策略（由业务提供）

退避是否发生、持续多久，高度依赖业务：哪些错误值得退避、是否指数增长、上限多少。所以 worker3 **不规定策略**，只负责记录**连续失败次数**，
由业务提供的函数计算退避时长（用户 2026-11-06）：

```go
// worker3.Config
InitBackoff func(key core.ObjectKey, failures int, err error) time.Duration
```

| 参数 / 返回 | 含义 |
|-------------|------|
| `failures` | 该 key 在本节点**连续**失败的 Init 次数，含本次（首次失败为 1） |
| `err` | Init 返回的原始错误（进程内传递，`errors.Is` / `status.Code` 可用；工厂或 Init 的 panic 为 `core.ErrServerPanic`） |
| 返回 `> 0` | 这段时间内不再 Init，`Dispatch` 直接返回 `err` |
| 返回 `<= 0` | 不退避，但这次失败**仍计入**连续次数（例如「前 3 次立即重试，之后指数退避」） |
| 函数为 nil（默认） | 不退避、不计数，所有失败都是普通失败（与 v1 相同） |

- 调用约定：在 worker goroutine 上、Init 失败之后、**不持任何锁**时调用；必须快速返回、不阻塞；不同 key 可能并发调用；
  panic 被 recover、记日志，按返回 0 处理。
- 框架不设退避上限：策略整体归业务；误配置的超长退避可以用 `Kick` 结束（§8.4）。
- **连续**按「重试准入」定义：失败记录的逻辑遗忘时刻是 `forgetAt = until + InitFailureWindow`；在 `forgetAt` 之前**被准入**的下一次 Init
  延续这一轮（无论它何时失败——Init 本身可能很慢），之后才准入的从 1 计数。计数在以下情况归零：Init 成功；下一次 Init 没有在 `forgetAt` 之前被准入；
  记录被迁移删除；Init 期间登记了 close / kill（§8.3）。

### 8.3 失败表与准入

失败记录放在一张独立的小表里，不占 worker 表、不占 goroutine，也不是 worker 生命周期中的一个状态：

```
 failures (one mutex; an atomic length makes "table is empty" lock-free)
   key -> { failures, until, err, routeKey }           forgetAt = until + InitFailureWindow

 admit(key)   -- the create callback of GetOrSetAndDo: bucket write lock held, key absent from the worker map
   closed                              -> ErrClosing, create nothing
   namespace contains ':'              -> InvalidArgument, create nothing (checked on creation only, 4.6)
   inside ONE table critical section (skipped while the table is empty):
       now := clock(); rec := copy of failures[key]
   rec exists && now <  rec.until      -> rec.err, create nothing        (backoff in force)
   rec exists && now <  rec.forgetAt   -> inherited = rec.failures       (this attempt continues the streak)
   otherwise                           -> inherited = 0
   w := newWorker(key, inherited); live++; store w
 after unlock: go w.run(); enqueue on w

 Init failed with err   -- on the worker goroutine, no lock held, the worker is still in the map
   unless (routing error, no policy, or closed):
       n := inherited + 1; ttl := policy(key, n, err)
       failures.record(key, n, now + max(ttl, 0), err)
   common tail of EVERY failed Init (8.1), including the routing-error exit:
       seal(err), noting in that critical section whether a close / kill flag is registered;
       after unlocking, if one is: failures.delete(key);
       remove(self), live--; then fail queued (never before the removal); exit

 Init succeeded
   table not empty -> failures.delete(key)
```

**为什么退避期内不会出现新的 Init**：两条顺序规则就够了——(1) 失败的 worker **先写记录、后从 map 摘除**；(2) 准入**在桶写锁内**查表，且只在 key 不在 map 中时发生。
同 key 的下一个 worker 只能在前一个被摘除之后准入，那时记录已经写入，准入一定看得到它。同一个 key 任意时刻至多一个 worker（INV-6），
所以同一个 key 不会有两个 Init 并发地写它的记录；但准入、`Kick` / `Kill`、清扫、迁移处理也会读写同一条记录，所以对表的每一次访问都在表锁内完成，
读到的字段在锁内复制出来再用，不把记录的指针带出锁。

- **Init 期间收到过关闭请求的 worker 不留下记录**：封口时若发现已登记 close / kill，就在出 mailbox 锁之后、摘除自己之前把该 key 的记录删掉（计数随之归零；
  `w.mu` 与表锁不嵌套）。这一步在**所有** Init 失败共用的收尾里，不只在写了记录的那条路径上：延续旧记录的重试若以路由类错误失败，它没有改写记录，
  但同样要删掉留下的那一条。顺序是「先写、封口时再撤销」而不是「先看标志再决定写不写」，
  这样与迁移处理（先给 worker 置 `close(Migrating)`、后删除表中 `!isMe` 的记录，§12.2）之间没有空隙：要么 worker 封口时看到了标志并自己撤销，
  要么它封口在前、记录写得更早，随后的表清理一定看得到这条记录。否则一个跨过环更新的 Init 会在迁移处理之后留下一条不属于本节点的记录，
  让之后误投到本节点的请求拿到陈旧的 Init 错误而不是 `ErrWrongNode`。
- **准入的时刻就是它取到表锁的时刻**：`now` 在表锁内采样，与读记录在同一个临界区。清扫同样在表锁内采样自己的 `now`。于是「在 `forgetAt` 之前被准入」
  与「记录是否已被清扫」不会矛盾：准入先取到锁，它一定在 `forgetAt` 之前、一定看得到记录；清扫先取到锁并删除了记录，说明那一刻已经过了 `forgetAt`，
  随后的准入采样到的时间只会更晚。若在表锁之外采样（哪怕在桶写锁内），清扫可以插在采样与读表之间，让一次窗口内的准入丢掉计数。
  「下一次 Init 被准入」指的是这个时刻，而不是新 goroutine 实际进入 Init 的时刻。
- `newWorker` 在临界区内只分配框架元数据，不调用工厂、不调用 Init、不启动 goroutine；这些都在出锁之后。
- 只有准入成功的一方启动 runner；并发的请求在新 worker 上排队，共享这一次 Init。
- **只在「worker 不存在、准备新建」时查表**（用户 2026-11-10）：`Dispatch` 命中已有 worker 的路径从不访问失败表，热路径的开销与没有退避功能时完全相同。
  查不到 worker 之后，表非空才取表锁：先在进入桶写锁之前查一次，退避期内直接返回记录的错误（持续重试一个退避中的 key 不会反复争用桶写锁）；
  否则进入 `admit`，在桶写锁内再做权威判断。
- `ttl <= 0` 的记录一写入就已到期，对调用方而言与普通失败相同（下一次 `Dispatch` 立即重新 Init），区别只是保留了计数。
- **停机屏障**也在同一个回调里：`closed` 在桶写锁内复查，`live++` 与发布在同一个临界区（§12.3）。

这张表取代了上一版的「墓碑」（失败的 worker 留在 map 里充当记录）。墓碑让 worker 表里出现第二种住户：所有扫描、`Exist`、`Count`、tick、淘汰都要识别并跳过它，
替换它需要给 map 新增 `Compute` 原语，计数要一套「预留—撤回—按身份扣减」的协议，回收要周期性地扫整张 worker 表。
独立的表把这些全部换成两条顺序规则；它只在冷路径上被访问（新建不存在的 key、Init 的成败、Kick / Kill、迁移、清扫），表为空时一把锁也不取。

### 8.4 大小、遗忘与清除

- **不设上限**（用户 2026-11-10）：表里的记录数等于「退避期加保留窗口内 Init 失败过的不同 key 的数量」。能让它无限增长的只有随机 key，而随机 key 是攻击流量，
  应该在业务前侧就被拒绝，不该靠框架里的一个上限来兜——上限满了以后牺牲的反而是正常 key 的退避。上一版的 `MaxFailureRecords` 与表满时的降级分支因此删除，
  用 `hive_worker_failure_records` 观测表的大小。
- **遗忘**：逻辑上由 `admit` 按 `forgetAt` 判定，与物理回收的时机无关。物理回收由 manager 每 10s 清扫一次（表非空时）：持表锁遍历，删除 `now ≥ forgetAt` 的记录。
  它不承担正确性，只为再也没有请求的 key 归还内存。
- **重建**：Go 的 map 删除元素后不归还已经分配的桶，一次大面积故障撑大的表在记录过期后仍占着内存。所以清扫之后若表的长度已经降到高水位的一半以下，
  就把剩余记录拷贝到一张新表、替换旧表，并把高水位重置为当前长度。重建在表锁内完成，摊还下来每条记录至多被多拷贝一次。
  新表必须按当前长度 `make` 后逐项拷贝：`maps.Clone` 会沿用原表的容量，归还不了内存。
- **删空即释放**：清扫只在表非空时运行，所以「记录被 Init 成功、迁移、撤销逐条删到零」这条路径不能指望它来重建。任何一方在表锁内删掉**最后一条**记录时，
  直接丢弃旧 map 并把高水位归零（O(1)，不拷贝）；下一条记录写入时再分配新表。这样「表为空时一把锁也不取」仍然成立，空表也不会一直占着故障期撑大的内存。
- **清除**：
  - 迁移：`CheckAndKickObjects` 在同一次处理里删除 `!isMe(routeKey)` 的记录——归属已经变了，发到本节点的请求应该得到 `ErrWrongNode` 而不是陈旧的 Init 错误。
  - `Kick` / `Kill`：除了给 worker（如果有）置标志，表非空时**总是**令该 key 的记录 `until = min(until, now)`：**结束本次退避，但保留连续次数**，
    且不会延长已经结束的退避；逻辑遗忘时刻随 `until` 一起提前。强制重试再失败时策略看到 `failures + 1`（§19 Q17）。
    不以「map 里有没有 worker」为条件，是因为失败的 worker 在写完记录、封口之后到摘除之前还留在 map 里：那一刻的 Kick 只看到一个已经结束的 worker，
    若因此跳过表，退避就结束不了。
    按 Kick / Kill 到达的时刻分三种结果：Init 进行中、**封口之前**到达——标志被登记，Init 若失败，收尾会删除记录，计数归零（§8.3）；
    **封口之后**（尚未摘除或已经摘除）到达——只结束退避，保留计数；Init 成功——记录本来就被删除，对象按标志关闭。
  - 停机：`closed` 之后准入已经关闭，表不再被读取。manager 在停机扫描之后清空并**关闭**这张表（之后的写入被拒绝，跨过 `Stop` 的 Init 失败不会再留下记录），
    同时把 `failure_records` 指标扣回——它是进程内共享的 collector，不能把已停机的 manager 的记录留在上面。
- 失败表里的 key 不是对象：不计入 `Count()`，`Exist()` 返回 false，tick、淘汰、探测、`IterateShard` 都看不到它。

### 8.5 交互

| 机制 | 行为 |
|------|------|
| stateful 锁 | 退避中的 key 不持锁：Occupy 在 Init 出错时会回滚 Release（Release 失败只记日志，sweep_lock 会后台重试） |
| `TryExecute` / `TryDispatch` | `ErrObjectNotExist`；middleware 的 bypass 回落到 Dispatch，拿到 Init 的错误 |
| 客户端 | 收到 Init 的原始错误（由 middleware 转成 status）；若业务让它带 `RetryInfo`，客户端会快速重试并快速失败（C13），代价很低 |
| 停机 | `closed` 之后 Init 失败一律按普通失败处理，不再写记录 |
| Init 结果中的关闭标记 | dispatcher 的 `ManagedObject.Init` 先还原（`result == nil` 时改为 `FailedPrecondition`），worker3 与策略看到的都是还原后的错误（§7.1） |
| Init 期间登记了 close / kill | Init 失败时不留下记录（§8.3）：关闭请求针对的是这个实例，它的失败不值得记住；这也让迁移处理不会漏掉跨过环更新的 Init |

---

## 9. Destroy 并发控制（R5）

```
 destroySem := make(chan struct{}, DestroyConcurrency)   // one per manager, shared by its workers

 await-permit:  for {
                  lock; if kill { unlock; kill path (no token held) }; parked = true; unlock
                  select {
                  case destroySem <- struct{}{}:
                    lock
                    if kill { unlock; <-destroySem; kill path }     // kill and token ready together
                    state = destroying; exec = pinned; unlock        // later Kill calls are no-ops
                    goto destroying
                  case <-notify:                                     // only "re-check", never "kill"
                  }
                }
 destroying:    Destroy(reason); <-destroySem
```

- **只限 Destroy 阶段**：halting、sealing、bypass-wait 都不占名额，worker 在真正要调用 `Destroy` 时才申请。能 Destroy 的时刻只有 worker 自己知道
  （每个对象 halting 多久、排空多少任务、要不要等 bypass 各不相同），若在发起关闭时就分配，名额会在整个排空期间被占着，又回到 v1「长尾拖住一批」的问题。
  长尾 Destroy 只占自己的名额，其余对象持续补位。
- **为什么不经过 manager**（用户 2026-11-09）：由 manager 发放名额需要 worker → manager 的反向消息，早期评审中多项问题出在这个反向协议上
  （被 kill 的申请者占着名额、manager 必须活到所有 worker 结束、退出时 inbox 里还有未处理的归还）。信号量把这些边界整体消除：
  - 申请与归还都在 worker 自己的 goroutine 上，没有消息，也就没有「来自哪一代 worker」「丢失」「发送后卡死」的问题；
  - 拿到令牌后立即进入 Destroy，而 Destroy 不可窃取（§10.2），所以窃取者永远不需要替 worker 归还名额；
  - 等待中的 worker 被唤醒就离开 `select`，自动退出等待队列；它在锁内看到 kill 才走 kill 路径，不占名额。
- **kill 与令牌同时就绪**：`select` 可能选中令牌。所以拿到令牌后在 `w.mu` 内复查 kill，有就归还令牌、走 kill 路径；
  否则在同一临界区里置 `state = destroying`——「是否走普通 Destroy」与「之后的 Kill 是否生效」由这一个临界区决定。
- **陈旧唤醒**：`notify` 可能是陈旧的（§4.4），所以它只让 worker 回到循环复查，从不被当作 kill；
  否则一个延迟到达的入队唤醒会让普通关闭以 ForceKill 绕过名额。
- **顺序是尽力而为**：线性化点是「worker 阻塞在 channel 的发送队列上」，Go 按这个顺序发放令牌；进入 await-permit 的先后不等于进入发送队列的先后，
  陈旧唤醒后重新等待还会排到队尾。设计只承诺「不饿死」，不承诺严格 FIFO。
- **名额不设租约超时**：超时归还会让真实并发随时间无上限增长（每过一个超时周期又放进一批卡住的 Destroy）。卡住的 Destroy 永久占一个名额，
  这是业务缺陷，由卡死探测以 `kind = destroy` 报告（§4.7）。
- **观测**：`destroying` 与 `destroy_waiting` 两个 gauge 由 worker 在进出相应阶段时加减。
- 所有关闭原因共享同一组名额。Kill 是紧急路径，**豁免**名额（kill 路径不触碰 `destroySem`，用户 2026-11-06）：`DestroyConcurrency` 限制的是「普通 Destroy」的并发，
  已有 N 个普通 Destroy 时再来 M 个 Kill，真实 Destroy 数是 N+M。
- **容量规划**：批量关闭（迁移、停机）的排空速率是 `DestroyConcurrency / 单次 Destroy 耗时`。它既要低到不压垮存储，又要高到让迁移中的对象在客户端重试预算内
  完成交接（§18）。默认值 64 沿用 v1 的 `DestroyBatch`，需要按业务的 Destroy 耗时调整。

---

## 10. Kill（R6）

### 10.1 假设与目标

用户给出的假设：**被 Kill 的对象已经阻塞在业务逻辑中，且在 Kill 过程中不会醒来**。在此前提下，目标是：

- 框架自身的状态（mailbox、worker 私有字段、`ManagedObject` 的字段）没有数据竞争；
- 卡住的 worker 醒来之后**不再触碰任何状态**，静默退出；
- worker 并没有卡住时，Kill 不与它争抢，而是让它自己在串行顺序中完成销毁。

### 10.2 执行权交接

```
 worker goroutine                          Kill caller
 ----------------                          -----------
 lock; pop entry; exec = stealable; unlock
 run user callback ... (blocked)
                                           lock
                                           exec == stealable -> exec = stolen
                                           seal(ErrObjectMoved)
                                           take queued entries; unlock
                                           go fail(queued entries, ErrObjectMoved)   (never waited for)
                                           cancel halting ctx if any
                                           bypass.End()                  (admit no more; do NOT wait)
                                           Destroy(ForceKill); remove(self w); live--
 ... callback returns (after Kill)
 lock; exec == stolen -> unlock; return    (touches nothing else)
```

- worker 在置 `exec = stealable` 之前完成的所有写（包括之前所有任务对 `ManagedObject` 的写，如 `RegisterStream`），经同一把锁的
  unlock → lock 对窃取者可见。这正是 P4b 中 v1 缺失的 happens-before 边。
- **交接边界是整个任务，不是业务回调**。dispatcher 的任务包装在业务回调**之前或之后**还会修改框架状态，例如 Disconnect
  任务先 `UnregisterStream` 再进入业务的 `Disconnect` 并卡住，Connect 任务在 `OnConnect` 返回后才 `RegisterStream`——这些写发生在 mailbox
  解锁之后，不经过这次交接。worker3 无法看到任务内部的边界，所以由 `ManagedObject` 自己保证：stream 列表与 `destroyed` 标志由
  `ManagedObject.mu` 保护；`Destroy` 先置 `destroyed`，之后的 `RegisterStream` 直接关闭该 stream 而不登记，`UnregisterStream` 成为空操作；
  关闭请求是原子量，被窃取的任务事后再写它也无害（没有人再读）。于是窃取者的 `Destroy` 与被窃取任务的框架尾声之间有锁建立的顺序，不依赖「任务卡在哪一行」。
  这条要求写进 `core.ManagedObjectI` 的契约：**`Destroy` 可能在另一个 goroutine 上、与一个卡住的任务并发调用**；ManagedObject 中会被任务与
  `Destroy` 同时触及的状态必须自行同步。
- **`ManagedObject.mu` 只保护元数据**：锁内只读写 stream 列表与 `destroyed`，不调用任何回调、不做网络发送。`Destroy` 在锁内置 `destroyed` 并摘走 stream 列表，
  **出锁后**才依次 `ss.Close`、调用用户 `Destroy`、释放分布式锁；`RegisterStream` 发现 `destroyed` 后出锁再 `ss.Close`；`BeginDestroy` 在锁内取
  stream 列表快照，HALTING 在后台 goroutine 中发送；日志里的列表长度也在锁内取值。否则「`Destroy` 持锁 → 自定义 `ss.Close` → `UnregisterStream` 再取同一把锁」会自死锁。
- kill 路径的第一个临界区（worker 自己执行时，或窃取者置 `exec = stolen` 的同一个临界区）同时置 `state = destroying` 并封口：
  此后的 close / tick 被置位方丢弃，第二个 Kill 看到 `destroying`（或 `stolen`）直接返回，淘汰与 tick 扫描不再理会它。
- **窃取 = worker 私有状态的所有权转移**：窃取者在自己的 goroutine 上执行的正是 worker 收到 kill 标志时会执行的**同一个** kill 路径，
  因此 worker 身上的所有「义务」都被一并履行：取消 halting 的 ctx、关闭 bypass 准入、`objects` gauge、`live--`（以及停机后归零时关闭 `allDone`）。
  窃取只发生在 `exec == stealable` 期间，而持有 Destroy 令牌的 worker 处于 `exec = pinned`，所以窃取者从不需要处理名额。设计上不存在第二份销毁逻辑。
- worker 醒来后在同一把锁里看到 `stolen`，立即返回，不执行 defer 之外的任何逻辑；worker 的 defer 中也没有触碰共享状态的代码。
- **业务状态不在保证之内**：回调在卡住之前写过的业务字段与窃取者中用户 `Destroy` 的读之间没有 happens-before（B6）。
  这是 Kill 危险契约的一部分，写进 `Kill` 的注释。被窃取的那个在途请求不会得到 worker 给出的结果，调用方靠自己的超时结束等待
  （保留 Task 闭包契约的代价）。

可以被接手的（`exec == stealable`）：业务任务、`IterateShard` 任务、tick，以及 bypass-wait——它们的共同点是 worker 正被**业务代码**拖住，而这正是 Kill 要兜底的情况。
**不可**接手的（`exec == pinned`）：Init、BeginDestroy、Destroy——Init 中途接手会泄漏分布式锁，Destroy 被接手会重复销毁，BeginDestroy 按契约立即返回（§6.5），
没有接手的必要；这与 `WorkerManagerI.Kill` 现有的注释一致（「不应在 Init/Destroy 等生命周期回调卡死时使用」）。

**Kill 不等在途 bypass**（与 v1 相同；上一版改成等待，用户 2026-11-10 否决）。kill 路径只 `bypass.End()`，随即 Destroy。因此 `Destroy(ForceKill)` 可能与仍在执行的 bypass 并发：

- 框架自身的状态仍然没有竞争：bypass 路径只读 `w.mo` 与 `ManagedObject.Object()`（Init 之后都不再改写，Destroy 也不清空它们），事后只写关闭请求（原子量）、
  给 `w` 置一个会被丢弃的 close 标志（`w.mu` 内）、归还 bypass 计数（`ScopedWaitGroup` 的锁内）。迟到的关闭请求绑定在旧实例上，不会影响同 key 的新实例（§7.2）。
- 业务状态不在保证之内：bypass 的 handler 可能在用户 `Destroy` 执行期间或之后读业务对象。这与「被窃取的回调事后醒来」同属 Kill 的危险契约，写进 `Kill` 与 bypass 的注释。

### 10.3 两条路径

| worker 当前状态 | Kill 的行为 | Kill 返回时 |
|-----------------|-------------|-------------|
| 被业务代码拖住（`exec == stealable`：执行业务任务 / `IterateShard` 任务 / tick，或在等在途 bypass） | 窃取并在调用方 goroutine 中完成销毁（上图）。框架无法判断回调是否真的卡死，`exec == stealable` 只表示处于执行区间；「已冻结」由调用方保证，这是 Kill 危险契约的一部分 | 已 Destroy、已摘除 |
| 其他（空闲、Init 中、BeginDestroy 中、halting 等待中、等名额） | 置 kill 标志并唤醒，不等待；worker 在下一次检查时以 ForceKill 立即销毁（跳过 halting、在途 bypass 与名额） | 只保证请求已登记 |
| 正在 Destroy | 无事可做 | 立即返回 |
| 失败表中有该 key 的记录（无论 map 里有没有 worker） | 在上面的处理之外，结束本次退避，保留连续失败次数（§8.4） | 立即返回 |

被 Kill 的对象：排队条目以 `ErrObjectMoved` 完成，销毁期间新的 `Dispatch` 得到 `ErrObjectMoved`，Destroy 返回后才从 map 摘除（G3；v1 先摘除再 Destroy，C14）。

**Kill 的完成不依赖任何任务行为**：kill 路径（无论由 worker 自己还是由窃取者执行）里唯一会运行用户代码的步骤是用户的 `Destroy(ForceKill)` 本身。
排队条目的错误完成交给单独的 goroutine（§4.3），在途的 bypass 不等，被拖住的回调被窃取。

### 10.4 Kill 做不到的事

- 卡在 Init 或 Destroy 中的对象无法被 Kill 解救：这两步是业务的生命周期回调，中途接手会泄漏锁或重复销毁。Kill 只登记标志（Init 返回后生效）或什么也不做（Destroy 中）。
- Kill 自己执行的 `Destroy(ForceKill)` 若卡住，Kill 调用也随之不返回（窃取路径）——Destroy 是销毁本身，没有可以再退的一步。
- `BeginDestroy` 不在此列：按契约它立即返回，dispatcher 的实现不在其中做网络发送（§6.5、§13）。

---

## 11. bypass（R8）

- **准入**：复用 `syncx.ScopedWaitGroup`。HEAD 版本已经修复 findings B8 中的两个 bug（`c088e11`），并通过回归测试，worker3 原样使用，不新增方法。
- **窗口**：Init 成功后 `Begin`；halting 开始时 `End`；bypass-wait 中 `Wait`，之后才 Destroy。Init 失败的 worker 从不 `Begin`。
  Kill 是例外：它只 `End`、不 `Wait`（§10.2）。
- **halting 竞争**：竞争的根源是 bypass 在调用方 goroutine 里**读** `ManagedObject.halting`（`tryBypass` 用了 `WrapTaskWithHaltingCheck`）。
  worker3 的做法是**去掉这次读取**：准入是 bypass 唯一的检查，已准入的 bypass 即使随后对象进入关闭也照常完成，
  正常关闭的 worker 在 Destroy 之前等它们返回。`ManagedObject.halting` 因此继续只在 worker goroutine 内读写，不需要原子量。
  `WrapTaskWithHaltingCheck` 的注释写明只能用于排队执行的任务。
- **为什么 bypass-wait 在封口之后**：若在队列仍开放时等待，bypass 内同步 `Process` 同一对象会形成「worker 等 bypass、bypass 等 worker」的环；
  封口之后它立即得到 `ErrHalting`。
- **bypass 计为活跃**（2026-11-10，按仓库根 `compare.md` W2 调整；v1 不计）：准入成功后置访问位，返回时再置一次；准入失败的不计。
  持续被只读请求访问的对象不是空闲的——把它淘汰只会换来一轮无谓的 Destroy / Init，以及这期间请求的 `ErrHalting` 重试。访问位是原子量，bypass 路径不取 `w.mu`（§12.6）。

---

## 12. manager 事件循环（R9）

### 12.1 输入与处理

```
 for {
   select {
   case req := <-inbox:       migrate -> scan every bucket, reply
                              stop    -> scan every bucket, reply, close(done), return
   case shard := <-tickC:     set the tick flag on the running workers of one shard     (if TickDuration > 0)
   case shard := <-probeC:    probe the workers of one shard                            (if StuckThreshold > 0)
   case <-evictC:             eviction scan                                             (if eviction enabled)
   case <-sweepC:             sweep the failure table                                   (if it is not empty)
   }
 }
```

每个事件**处理到底**再取下一个；处理器只对每个 worker 持 `w.mu` 片刻读写几个字段，从不执行用户代码，从不等待 worker。manager 的输入只来自调用方和自己的定时器。

上一版把迁移、停机、淘汰做成「扫描任务」，每轮循环只扫一个桶、与其他事件交替，并为此定义了任务排队、迁移请求合并、停机接管进行中的迁移等规则。
分块是为了不让一次 O(N) 的扫描推迟**名额发放**——那时名额还由 manager 发放。名额改成信号量之后，manager 手里已经没有任何怕被推迟几十毫秒的事件：
tick 与探测的分片在 channel 里缓冲，Kick / Kill 不经过 manager，`Stop` 多等一次扫描的时间（百万对象约 0.1–0.2s）无关紧要。所以去掉分块：
一次扫描就是对所有桶的一个循环，没有扫描任务这个概念。

扫描回调内不得修改 map（桶锁不可重入，`hashmap.go:46-52`）；本设计的扫描只置标志，不需要修改 map。

**实现采用「快照后处理」**（2026-11-11）：每个桶先在读锁内把 worker 指针拷贝到 manager 循环复用的缓冲里，再在桶锁之外逐个处理。
桶读锁只被持有一次拷贝的时间；调用方给的判断函数（`isMe`）与 `IterateShard` 的回调因此从不在桶锁内执行，不受「桶锁内禁止用户回调」的限制。
快照里的指针可能过时，但对已结束的 worker 置标志是空操作；§12.2 / §12.3 的论证只依赖「创建与插入同在桶写锁内」，在快照下仍然成立：
每个桶在被拷贝的那一刻，之前完成的创建都在快照里，之后的创建都能读到更新后的状态（新环 / `closed`）。

### 12.2 CheckAndKickObjects（环更新）

调用方（dispatcher 事件循环）发送 `migrate{isMe, reply}` 并等待 `reply`。manager 扫描全部桶：`!isMe(key)` 的 worker 置 `close(Migrating)`；
再删除失败表中 `!isMe` 的记录；然后回复。**不等待 Destroy 完成**。

`isMe` 的入参是完整的 `core.ObjectKey`（用户 2026-11-11，§19 Q31）：框架按 `RouteKey` 判断归属，同一个入口也能按 namespace 或对象筛选
（open-issues.md O15 的「按条件批量关闭」因此不需要新的扫描入口）。失败表的记录只存了 routeKey，询问时由表的 key 与它拼出完整的 `ObjectKey`。
`isMe` 是调用方的回调，在所有锁之外执行：worker 表的扫描用快照（§12.1）；失败表先在表锁内克隆一份，出锁后逐条询问、再逐条删除。

- 正确性不依赖等待：D1–D2 + 创建与插入同在桶写锁内（A10）保证，读到旧环的对象一定在它的桶被扫描时已经在 map 中并收到关闭标志；
  标志不会丢（§4.2）。新 owner 在旧实例释放锁之前得到 `ErrWrongFlag` 并重试——这一点与 v1 相同，v1 的 verify 等待只是尽力确认，不是正确性条件。
- 能保证的是「**最终**关闭所有旧环对象」，不是「旧环对象不会再执行任何业务」：位于靠后桶的对象可以在扫描到达之前完成 Init
  并处理一些业务，直到它的桶被扫描。它持有分布式锁，是此刻唯一的实例，所以不会出现双实例；v1 的扫描同样不是瞬时的。
  扫描经过之后才创建的对象，与任何新建对象一样由 Init 中的路由校验（新环）拒绝。
- 好处：dispatcher 事件循环只同步等待一次扫描（百万对象约 0.1–0.2s），不再被迁移阻塞十几秒（C1）；续锁的派发与 `ctx.Done`（注册失效后的隔离）至多被推迟这一次扫描的时间。
- 返回时的后置条件：扫描到达各桶时已在其中、不属于本节点的对象都已登记关闭。

### 12.3 Stop 与 WaitStop

`provider.WorkerManagerI` 的注释本来就是「`Stop` 开始关闭流程」「`WaitStop` 等待所有对象关闭完成」，v1 两个都不符合
（`Stop` 阻塞、`WaitStop` 只等调度 goroutine，C6）。worker3 按注释拆分：

```
 Stop():      closed.Store(true) -> post stop{reply} -> wait reply or done   (returns once every close is registered)
 manager:     scan every bucket: worker -> close(Shutdown)
              reply to the Stop caller; close(done); stop the timers; return
 worker:      if live.Add(-1) == 0 && done is closed { close allDone once }
 manager:     after close(done): if live.Load() == 0 { close allDone once }
 WaitStop():  wait until done (stop scan finished), then until one of:
                  allDone closed                                 (all objects finished)
               or live did not decrease for StopStallTimeout     (log remaining, return)
               or StopWaitMax > 0 elapsed                        (log remaining, return)
```

- **manager 在停机扫描完成后立即退出**：worker 的收尾（排空、等名额、Destroy、摘除）不需要 manager——名额是信号量，worker 也不向 manager 发消息。
  `CheckAndKickObjects` / `Stop` 在发送与等待回复两个阶段都与 `done` select，manager 退出后立即返回（排在 stop 之后的请求因此直接返回：
  此时所有对象都已登记关闭，迁移的后置条件自然成立）。
- **准入屏障**（修正 C2）：`Stop` 先置 `closed`，manager 后扫描；`admit` 在桶写锁内复查 `closed`，`live++` 与发布在同一个临界区。同一个桶上，
  要么创建先于扫描（扫描一定看到它，`live` 已经计入），要么扫描先于创建（创建一定读到 `closed == true` 并返回 `ErrClosing`）。
- **`allDone` 以停机扫描完成为屏障**：「`closed` 置位后 `live` 只减不增」**不成立**——`admit` 可能在桶写锁内已经读到 `closed == false`、
  尚未 `live++` 时，`Stop` 置位 `closed`，最后一个旧 worker 把 `live` 减到 0；若此时就关闭 `allDone`，随后发布的新 worker 还没结束 `WaitStop` 就返回了。
  停机扫描完成之后才成立：每个桶都在 `closed = true` 之后被扫描，扫描之前完成的准入已经计入 `live`、会被扫描看到，扫描之后的准入一定读到 `closed`。
  所以只有 `done` 已关闭时才允许关闭 `allDone`：worker 把 `live` 减到 0 时检查 `done`；manager 关闭 `done` 后再读一次 `live`。
  两边用同一个 `sync.Once` 关闭：manager 读到 `live == 1` 说明那次减一发生在它的读取之后，而 `close(done)` 在读取之前，所以那个 worker 一定看得到 `done` 已关闭。
- **停滞判断**：`WaitStop` 每 500ms 读一次 `live`，连续 `StopStallTimeout` 没有下降就放弃；只要还有对象在退出就继续等，大规模停机可以全部完成。
  放弃时（停滞或硬上限）记录剩余数量，并扫描一次 worker 表，列出剩余对象的 key 与正在执行的接口（§4.7 的 `kind` 与名称；条数有上限）——停机扫描之后 manager 已经退出，
  卡死探测不再运行（§4.7），这份清单就是停机期间「谁卡在哪一步」的诊断。
- 完成判断以 `live` 为准（它统计的是「尚未结束的对象」，被窃取后仍卡在用户代码里的 goroutine 不计入）。
- `Stop`、`WaitStop` 都幂等，可以并发或重复调用。在 `Stop` 之前调用 `WaitStop` 会一直阻塞（与 v1 一致）。
- `Dispatcher.Close` 保持有界：放弃等待之后，剩余对象在后台走完自己的生命周期，不依赖任何已经退出的 goroutine。

dispatcher 不需要改：事件循环在 `ctx.Done` 时同步调用 `Stop`（现在很快返回），`Dispatcher.Close` 随后调用 `WaitStop`（有界地等待完成）。

### 12.4 Kick

`Kick(keys, reason)` **不经过 manager**：在调用方对每个 key 查 map，在 `w.mu` 内置 `close(reason)` 并唤醒；失败表非空时，同时结束该 key 的退避（§8.4）。
close 是 mailbox 里的可合并标志，所以 Kick 不等待 manager 或 worker、也不会丢——经过有界 inbox 就做不到这两点同时成立。
它仍可能短暂等待桶锁与 mailbox 锁（例如扫描正持有桶锁时）。
Kick 与迁移 / 停机扫描对同一个 worker 置的都是同一个幂等标志，彼此不需要顺序。

### 12.5 Tick

manager 持有 `internal/ticker.ShardedTicker`（分片摊平沿用 v1），收到分片号时 `shard == 0` 则轮次加一，然后遍历该分片，给每个 running 的 worker
置 tick 标志（只保留最新轮次，§4.2）。`nowMilli` 在 worker **执行** tick 时读取（v1 是投递时刻，tick 在队列中等待后已过期，§19 Q9）。
公开的 `Tick(shard, round)` 做同样的置位，在调用方执行。

### 12.6 淘汰

不再使用 `internal/evictor`（全局锁 LRU，每个任务一次加锁与链表移动，C5），也不在热路径上读时钟。每个 worker 有一个**访问位** `active`（原子量）：
worker **取出**业务条目时、以及业务回调**返回后**各置位一次；bypass **准入成功后**与**返回时**各置位一次（调用方 goroutine，不取 `w.mu`）；新建时为真。
置位都是「先读、为假才写」：热点对象上它几乎总是真，多数时候只有一次读，不会让并发的 bypass 调用方互相争抢这条缓存行。
返回后再置一次，是为了让一个跨了多轮扫描的长任务结束时仍被算作「刚刚活跃」，而不是从它开始的那一刻起算空闲。每个 `EvictDuration`：

1. 扫描全部桶。对每个 worker 在 `w.mu` 内：`active` 为真就清掉它并记 `idleSince = now`（「最近一次被看到活跃」的扫描时刻）；
   然后若它**可淘汰**——`state == running`、`exec == idle`、`biz == 0`、没有 kill / close 标志——把 `(worker, idleSince)` 放进一个只保留
   最久未活跃的 `EvictBatch` 个候选的堆（O(N log B)）。
2. 从候选中选出：空闲超过 `EvictMaxIdleTime` 的，以及对象总数超过 `EvictMaxObjects` 时最久未活跃的若干个，合计至多 `EvictBatch` 个。
3. 对选中的 worker 在 `w.mu` 内**复查**（仍可淘汰、`active` 仍为假），成立就直接置 `close(IdleKick)` 并计 `evict_objects_total`。

- 空闲时长的分辨率是一个 `EvictDuration`（淘汰最多晚一轮），换来的是热路径不读时钟、不取额外的锁，只有一次原子读和偶尔的一次写；`EvictMaxObjects` 是异步的软目标，不是容量上限。
- `exec == idle` 这个条件把「正在执行回调」的对象排除在外：它此刻不空闲。维护条目与 tick 不置访问位：扫描恰好碰上对象在执行 tick 时只是这一轮跳过它，
  不会刷新 `idleSince`，所以周期性的 tick 不会让一个没有业务请求的对象永远达不到空闲阈值。
- 访问位在 `w.mu` 之外，所以第 3 步的复查与 bypass 的置位之间没有互斥：复查之后才准入的 bypass 与「对象刚决定关闭、请求随后到达」是同一个固有的竞争
  （该 bypass 照常执行完，正常关闭会等它返回）。
- **在途的 bypass 不阻止淘汰**（限制）：mailbox 看不到在途的 bypass，`exec == idle` 只排除 worker 自己正在执行的回调。一次持续时间超过 `EvictMaxIdleTime` 的 bypass
  （准入时置的访问位已被扫描清掉，返回时才会再置）执行期间，对象可能被判定为空闲并开始关闭；它不会在这次 bypass 脚下被销毁——正常关闭在 bypass-wait 等它返回。
  bypass 按约定是短的只读调用；不为这种情况给每次 bypass 再加一个在途计数。持续时间在一个 `EvictDuration` 与 `EvictMaxIdleTime` 之间的 bypass 不受影响：
  它返回时的置位让对象从那一刻起重新计空闲。
- 不需要 worker 侧再复核：置位时 manager 持有 `w.mu` 并确认了队列里没有业务条目；置位之后才到达的请求与「对象刚决定关闭、请求随后到达」是同一个固有的竞争，
  请求得到可重试的 `ErrHalting`，重试时重建对象。外部 `Kick(keys, IdleKick)` 是无条件关闭。

### 12.7 卡死探测与失败表清扫

- **探测**：manager 持有第二个 `ShardedTicker`，一轮时长为 `StuckThreshold`；收到分片号就对该分片的每个 worker 做一次 §4.7 的探测。
  一轮探测是 O(N) 次「加锁、比较两个整数」，百万对象、阈值 10s 时约每秒 10 万次，占一个核的 1% 左右。
  `ShardedTicker` 的 channel 有缓冲、满了会丢事件：积压的事件被连续处理不会造成误报（判定看的是实际经过的时间），丢事件只让发现更晚。
- **清扫**：每 10s 一次，表非空时持表锁删除 `now ≥ forgetAt` 的记录；表缩到高水位的一半以下时重建一张新表以归还内存；表被删空的那一刻由删除方直接释放旧表，不依赖清扫（§8.4）。

停机进度由 `WaitStop` 自己判断（§12.3），不经过 manager。

### 12.8 续锁

用户把 refresh 列在「manager 串行处理」中。worker3 的处理是：**续锁的调度仍在 dispatcher**（周期由锁 TTL 推导，`HoldFlagExpire / 4`，用户 2026-11-06），
经 `IterateShard` 投进各 worker 的**普通队列**，与业务任务按 FIFO 串行执行（用户 2026-11-09）。

- 把调度搬进 worker manager，worker manager 就得知道锁的 TTL，破坏「ObjectManager 对 WorkerManager 透明」的原则（根 README §3.3）。
- 续锁需要的串行性——与该对象的其他回调互斥——由队列天然保证；**不因队列满而被拒**（§4.1），所以业务积压不会让续锁丢失，
  最多推迟 `QueueSize` 个业务任务的时间，相对 2h 的周期可以忽略。
- `IterateShard` 任务不计为活跃，修正 v1 中续锁被 LRU 当作访问的问题（C5）。
- **封口之后不再续锁**：sealing 之后 `IterateShard` 得到 `ErrObjectNotExist`。锁能撑多久以**最后一次成功续锁后的剩余 TTL** 为准：
  理想条件下（续锁按时执行且成功，默认周期 2h、TTL 8h）封口时至少还剩约 6h；续锁在队列中排队、续锁失败都会让实际余量更短。
  这段余量要覆盖封口后的排空、bypass-wait、等名额与 Destroy：卡住的 Destroy 或 bypass 会耗尽它，
  大批对象同时关闭、名额排队加上慢 Destroy 也会消耗它（例如 100 万个对象、`DestroyConcurrency = 64`、每个 Destroy 1s，排队约 4.3h——已经接近默认配置下约 6h 的理想余量；这种规模需要调大 `DestroyConcurrency` 或 `HoldFlagExpire`）。列为已知限制（§18），
  `destroy_waiting` 与 `stuck_total{kind="destroy"}` 可以观测到接近这个界的情况。
- 停机时 dispatcher 的续锁 ticker 随 ctx 取消而停止，这与上一条叠加后仍是同一个结论：
  放弃等待后仍在后台收尾的对象不再续锁，收尾时间超过锁的剩余 TTL 时锁会过期（`WaitStop` 放弃等待时的日志给出剩余对象）。
  若要兑现「关闭期间也续锁」，需要把续锁的生命周期延长到对象实际收尾（阶段二，与显式续锁一起）。

### 12.9 manager 的退出

manager 在停机扫描完成、回复 Stop 调用方之后关闭 `done` 并退出（§12.3）。它不持有任何 worker 需要的东西：名额是信号量，worker 不向它发消息，
失败表在准入关闭后不再被读取。退出之后，`CheckAndKickObjects` / `Stop` 与 `done` select 后立即返回；`WaitStop` 只依赖 `live` 与 `allDone`；
`Kick` / `Kill` / 公开的 `Tick` 本来就不经过它。

---

## 13. 跨包改动

| 包 | 改动 | breaking | 理由 |
|----|------|----------|------|
| `core` | `ObjectI.Tick(tickCount, nowMilli int64) error` | **是**（所有业务对象加 `return nil`） | R3 |
| `core` | `Task` 的注释：以 `err != nil` 被调用时必须立即返回，不得阻塞（此时对象可能已经销毁，调用它的也可能不是 worker goroutine） | 否（文档） | §4.3 |
| `core` | `ManagedObjectI` 新增 `CloseRequested() (CloseReason, bool)`；契约补充「`Destroy` 可能在另一个 goroutine 上与卡住的任务、在途的 bypass 并发调用（Kill）；`Object()` 在 Init 之后不可变，`Destroy` 不得清空它」「`BeginDestroy` 必须立即返回」「`CloseRequested` 可能与 bypass 调用方的写并发，必须是不阻塞、不加锁的读取，会在 worker 的 mailbox 锁内调用」 | 是（`ManagedObjectI` 的实现方：dispatcher 与各测试 mock） | §7.2、§10.2 |
| `core` | `CloseReason` 新增 `Requested` | 否（业务 switch 需要处理新值） | §7 |
| `core` | `CloseObject` / `DecodeCloseObject`（进程内的错误类型，实现 `Unwrap`） | 否 | §7 |
| `core` | `ManagedObjectI` 新增 `Activity()`：返回对象上正在执行的回调的标签（种类、名称、整数参数），仅用于诊断；必须是不加锁、不阻塞的读取，可被任意 goroutine 在任意时刻调用（含 `Destroy` 之后） | 是（同上，`ManagedObjectI` 的实现方） | §4.7 |
| `core` | 注释：`ObjectI.Destroy` 改为「每个对象生命周期至多调用一次，框架不重试；error 与 panic 只记日志，不影响锁释放与后续流程；重试与兜底由业务内部处理」；包注释同步；`ManagedObjectI.Init` 写明「返回 nil ⇒ `Object()` 非 nil」；`ObjectKey.Namespace` 写明不得含 `:`（C18，worker3 在新建对象时校验并返回 `InvalidArgument`） | 否 | R7、B4、C18 |
| `algo/container/concurrenthashmap` | 只修订包注释「回调函数限制」：现有措辞禁止回调「加别的锁」，而 worker3 的扫描与 `admit` 都在回调里短暂持有叶子锁（`w.mu`、失败表的锁）。改为：允许调用方自行保证锁顺序（只按「桶锁 → 叶子锁」获取、叶子锁内不回调本 map）的**短元数据临界区**；仍禁止回调本 map、等待 channel、网络操作与用户回调。**不新增方法**（上一版的 `Compute` 随墓碑一起取消） | 否（注释） | §8.3、§12 |
| `dispatcher` | `ManagedObject.mu`（锁内只操作元数据，§10.2）：保护 stream 列表与 `destroyed`；`Destroy` 先置 `destroyed`，之后 `RegisterStream` 关闭该 stream 而不登记、`UnregisterStream` 为空操作 | 否（内部） | §10.2 |
| `dispatcher` | `ManagedObject.RequestClose(reason)`、`CloseRequested()`：一个原子量，先到先得，可跨 goroutine 调用 | 否（新增） | §7.2 |
| `dispatcher`、`middleware/server` | 活动标签：`ManagedObject` 提供登记 / 清除 / 读取（几个原子量）；middleware 的 RPC、cast 任务以方法全名登记，dispatcher 的 stream Connect / Handle / Disconnect 任务与续锁任务各自登记，任务包装先处理 `err != nil` 的早退（此时对象可能为 nil），之后才登记，登记后立即 `defer` 清除（覆盖早退与 panic）；bypass 不登记 | 否（新增） | §4.7（用户 2026-11-10：卡死日志要带接口分类） |
| `dispatcher` | `ManagedObject.Tick` 识别用户 Tick 返回的关闭标记；`ManagedObject.Init` 还原 Init 结果中的关闭标记（`result == nil` 时改为 `FailedPrecondition`） | 否 | §7.1、§7.2 |
| `dispatcher` | `WrapTaskWithHaltingCheck` 注释写明只能用于排队执行的任务 | 否（文档） | §11 |
| `dispatcher` | `ManagedObject.Destroy`：记录用户 Destroy 的 error；关闭 stream、用户 Destroy、释放锁三步各自 recover，前一步 panic 不跳过后一步 | 否 | R7、B7 |
| `dispatcher` | `Occupy`：`InitObject` 返回 `(nil, nil)` 视为错误并回滚锁；`ObjectInit` 为 nil 时 `NewDispatcher` 报错 | 行为修正（需检查依赖现状的测试） | B4 |
| `dispatcher` | `Dispatcher.Destroy` 的关闭原因由 `ForceKill` 改为 `Requested`（§19 Q6） | 行为修正 | C7 |
| `middleware/server` | 普通 / cast / bypass 路径识别关闭标记，`RequestClose(Requested)` 后返回还原的结果（支持「成功并关闭」）；所有返回路径还原结果（§7.3）；`tryBypass` 不再使用 `WrapTaskWithHaltingCheck` | 否 | §7、§11 |
| `provider` | `WorkerManagerI` 注释：`Dispatch` 在对象进入关闭后返回 `ErrHalting`，`TryDispatch` 在封口前仍可入队；`CheckAndKickObjects` 返回时只保证已登记关闭；`Stop` 建立准入屏障并登记关闭后返回、`WaitStop` 有界地等待对象全部销毁，两者幂等；`IterateShard` 的 dispatch 不得保存到回调之外，投递到普通队列、不受 `QueueSize` 限制、只用于低频维护任务，封口后返回 `ErrObjectNotExist`；`Kill` 的两条路径与危险契约 | 否（文档；`Stop` 的阻塞时长变短） | §4.1、§10、§12 |
| `provider` | `CheckAndKickObjects(isMe func(core.ObjectKey) bool)`、`IterateShard(shard, fn func(core.ObjectKey, dispatch) bool)`：两个回调都拿到对象完整的 `ObjectKey` | **是**（`WorkerManagerI` 的实现方与调用方：dispatcher、`standards/worker`、各 mock） | 用户 2026-11-11（§19 Q31）：让迁移入口与遍历入口都能按 namespace / 对象筛选，不增加负担 |
| `standards/worker` | 测试中的 `ObjectI` / `ManagedObjectI` mock 机械更新（Tick 返回 error、`CloseRequested`、`Activity`），保持可编译。worker3 是否取代它，由人工复审 worker3 之后决定 | — | §19 Q11 |
| `standards/worker2` | **移除**（2026-11-11 已移除）；根 `README.md`、`standards/README.md`、`internal/README.md` 中工作区尚未提交的 worker2 内容一并改写为 worker3。`internal/fifo` 保留，改由 worker3 使用 | — | §19 Q11 |
| `tests/integration`、`tests/benchmark` | `TestObject.Tick` 返回 error；增加切换到 worker3 的构造 | — | 验证 |
| 根 `README.md` | 指标表、文档地图；修正 §5「`Unavailable` 一律可重试」的过时表述（C19）；§4.4 的 stream 承诺按 §6.5 收紧（open-issues.md O10） | — | CLAUDE.md §2 |
| `dispatcher` | `ManagedObject.BeginDestroy` 不再同步发送 HALTING：锁内取 stream 快照后立即返回 `done`；每条 stream 各由一个后台 goroutine 发送 HALTING（各自 recover——它们不再处于 worker 对 `BeginDestroy` 的 recover 之内；互不等待，一条被对端流控阻塞的发送不推迟其他 stream 的 HALTING）；`done` 由另一处「全部 `RecvDone` 或 ctx 结束」的等待关闭，与发送是否返回、是否 panic 无关；只有期限到达才记 `halting_timeout`，ctx 被取消（Kill）不记。`ManagedObjectI.BeginDestroy` 的注释写明必须立即返回 | 否（内部） | C9；INV-8、Kill 的覆盖面（open-issues.md O1） |
| `dispatcher` | Connect 任务**先确认、后登记**：`OnConnect` 返回后，任务自己调用 `ss.ConfirmConnected(nil)`（业务已经确认过时它什么也不发），随后连接仍然有效（`ss.Context()` 未结束）才 `RegisterStream`，否则不登记。`core.ServerStream.ConfirmConnected` 的注释补一条约束：业务若自行确认，必须在 `OnConnect` 返回前**同步完成**（不得交给另一个 goroutine）——确认状态在发送之前就被置位，框架无法等待一次仍在进行中的确认。于是 stream 对 worker 可见时 CONNECTED 一定已经发出：HALTING 不会抢在它前面被客户端丢弃（C15）；stream server 的 RPC goroutine 随后的自动确认是空操作，不会与后台的 HALTING 争发送锁，`Destroy` 关闭 stream 后 RPC 一定能结束，被阻塞的发送随之返回（D11） | 否（`stream` 包不改，用的是公开的 `ConfirmConnected`） | C15；上一行的退出链以它为前提（open-issues.md O7） |
| `dispatcher` | streamToken 绑定 `*ManagedObject` 身份，旧连接迟到的 Handle/Disconnect 在新实例上被丢弃 | 否 | C10（用户 2026-11-10 确认，open-issues.md O2） |

`stream` 不改。`algo/utils/syncx` 不改。`concurrenthashmap` 不改代码。`internal/fifo` 复用（目前随 worker2 一起未提交，`internal/README.md` 的「谁在用」改为 worker3）。

---

## 14. 配置

| 字段 | 默认值 | 说明 |
|------|--------|------|
| `ObjectFactory` | 必填 | 为 nil 时 `New` panic（`WorkerManagerCreator` 无法返回错误，这是编程错误；v1 会静默地让所有 Init 失败） |
| `QueueSize` | 1024 | 排队的业务任务（`Dispatch` / `TryDispatch`）上限；`IterateShard` 任务与 tick 不计入 |
| `HashMax` | 377 | 桶数 = tick 分片数 |
| `TickDuration` | 0（关闭） | 一轮 tick 的时长 |
| `BeginDestroyTimeout` | 3s | halting 期限 |
| `DestroyConcurrency` | 64 | 同时处于**普通** Destroy 中的最大对象数，即 `destroySem` 的容量（取代 `DestroyBatch`；Kill 豁免，§9） |
| `StuckThreshold` | 30s（`<= 0` 关闭） | 同一个步骤（Init、任务、tick、BeginDestroy、等 bypass、Destroy）执行超过它即计 `stuck_total` 并告警（§4.7）；取代上一版的 `DestroySlowThreshold` |
| `StopStallTimeout` | BeginDestroyTimeout + 10s | `WaitStop` 连续这么久没有看到对象退出就放弃 |
| `StopWaitMax` | 0（不限） | `WaitStop` 的硬上限 |
| `EvictDuration` / `EvictMaxObjects` / `EvictMaxIdleTime` | 0（关闭） | 同 v1 |
| `EvictBatch` | 64 | 单轮淘汰上限 |
| `InitBackoff` | nil（关闭） | 退避策略 `func(key core.ObjectKey, failures int, err error) time.Duration`（§8.2） |
| `InitFailureWindow` | 1m | 退避结束后失败记录的保留时长；期间被准入的下一次 Init 才算连续（§8.2） |

不可配置的常量：fifo retain 64、失败表清扫周期 10s、`WaitStop` 检查周期 500ms、inbox 容量 16（只承载调用方的 `migrate` / `stop`）。

---

## 15. 指标

沿用 `hive_worker_*` 指标名与标签，便于替换后看板连续。worker 与 worker3 可能同时被链接（测试、过渡期），worker3 在首次 `New` 时惰性注册，
遇到 `AlreadyRegisteredError` 复用已注册的 collector（worker2 的做法）。

| 指标 | 类型 | 标签 | 说明 |
|------|------|------|------|
| `hive_worker_objects` | Gauge | `ns` | Init 成功、尚未 Destroy 的对象数 |
| `hive_worker_objects_total` | Counter | `ns`, `result` | `success` / `init_fail` / `backoff`（写入了失败记录的失败） |
| `hive_worker_destroy_total` | Counter | `ns`, `reason` | 新增 `requested`；未知值落 `unknown`（v1 落 `force_kill`，C7） |
| `hive_worker_dispatch_errors_total` | Counter | `reason` | `busy` / `closing` / `halting` / `moved` / `backoff` |
| `hive_worker_evict_objects_total` | Counter | - | 淘汰扫描复查后置了关闭标志的数量 |
| `hive_worker_destroying` | Gauge | - | 正在 Destroy 的对象数 |
| `hive_worker_destroy_waiting` | Gauge | - | 等待名额的对象数 |
| `hive_worker_stuck_total` | Counter | `kind` | 同一个步骤被观察到持续执行达到 `StuckThreshold`；`kind`：`init` / `rpc` / `cast` / `stream` / `tick` / `refresh` / `task` / `maintenance` / `begin_destroy` / `bypass_wait` / `destroy`（§4.7）；每个步骤只计一次 |
| `hive_worker_failure_records` | Gauge | - | 失败表当前的记录数，含已过退避期、尚未清扫的；表没有上限，持续增长说明有大量不同的 key 在失败（或有随机 key 的流量） |

---

## 16. 不变量（测试逐条验证，见 test-design.md）

| # | 不变量 |
|---|--------|
| INV-1 | 同一对象除 bypass 外的回调互不重叠。例外只有两种，都出自 Kill：窃取后窃取者的 Destroy 与被窃取的回调；kill 路径里「以错误完成排队条目」的 goroutine 与 Destroy（这些回调拿到的是错误、不接触对象） |
| INV-2 | 入队返回 nil 的条目恰好被调用一次；返回错误的从不被调用（`Dispatch`、`TryDispatch`、`IterateShard` 三个入口都成立）；`IterateShard` 的投递从不因 `QueueSize` 被拒。以错误完成一批条目时，在错误分支里阻塞的回调只会推迟同一批里排在它后面的条目，不推迟摘除、Destroy 与 Kill 的返回。「每个条目最终都被调用」以错误回调遵守「不阻塞」的契约为前提；违约的回调之后的条目可能一直得不到调用 |
| INV-3 | close / kill 标志不丢：worker 没有永久卡在回调中时，登记关闭的对象最终被 Destroy（或因 Init 失败而退出）；标志总是先于队列条目被处理 |
| INV-4 | Destroy 只对 Init 成功的对象调用，且恰好一次（worker 与窃取者之间也恰好一次） |
| INV-5 | worker 只在 Destroy 返回后（或 Init 失败时）被摘除；摘除按身份，不会删掉另一个 worker |
| INV-6 | 同一 key 在本节点的 worker 表里任意时刻至多一个 worker，至多一个 Init 在执行、至多一个对象处于 Init 成功到 Destroy 返回之间。已经摘除、仍在逐个完成排队条目的旧执行者（Init 失败的 worker、kill 路径的错误完成 goroutine）不算在内：它们只持有取出的列表，不再触碰任何生命周期状态 |
| INV-7 | 同时处于普通 Destroy 中的对象数 ≤ DestroyConcurrency，任何时候都成立（包括 manager 退出与 `WaitStop` 返回之后）；等名额的对象不饿死；每个令牌恰好取回一次；被 kill 的等待者不占名额；没有 kill 时绝不走 ForceKill（陈旧唤醒不被当作 kill）；kill 与令牌同时就绪时走 kill 路径并归还令牌 |
| INV-8 | 从进入 halting 到进入 sealing 的时间 ≤ BeginDestroyTimeout + 当前回调的执行时间；`BeginDestroy` 立即返回，即使某条 stream 的 HALTING 发送被对端阻塞。它不约束整个关闭的时长（排空、等 bypass、等名额、Destroy），也不约束后台发送何时返回：那是一个最终保证——Destroy 关闭 stream 之后 RPC 结束（其间 Disconnect 最多再等约 5s），发送随之返回 |
| INV-9 | RecvDone 之前入队的 stream 消息都在 Destroy 之前以 err == nil 执行；halting 中 `Dispatch` 不入队，不占用尾部消息的队列容量 |
| INV-10 | 正常路径调用 Destroy 时没有在途的 bypass；Kill 的 Destroy 不等在途 bypass，此时框架自身的状态仍无竞争（`-race` 下无报告），业务状态不在保证之内 |
| INV-11 | Stop 开始后不再创建新 worker；Stop 开始前创建的 worker 都会收到关闭；manager 在停机扫描完成后退出，之后所有 worker 仍能完成收尾；`allDone` 只在停机扫描完成后、`live` 归零时关闭，`WaitStop` 不会误判「全部完成」而提前返回；停滞超时或硬上限到达时允许带着剩余对象返回（记录剩余数量） |
| INV-12 | 对**写入了失败表且未被显式清除**的记录：退避期内不调用 Init，`Dispatch` 返回 Init 的错误；到期后的下一个请求重新 Init，再失败时策略看到 `failures + 1`；连续次数只在 §8.2 列出的情况下归零，且与物理清扫、重建的时机无关；`Dispatch` 命中已有 worker 时不访问失败表；清扫与重建不影响任何正确性结论 |
| INV-13 | Kill 窃取后，被窃取的 worker 醒来不再读写任何 worker / manager 状态；被窃取任务的框架尾声（如 `RegisterStream`）与窃取者的 `Destroy` 经 `ManagedObject.mu` 排序；`-race` 下无报告（含 P4b、Disconnect 前置写、OnConnect 返回后的尾声） |
| INV-14 | 同一 worker 至多一个未执行的 tick（标志），执行时拿到最新轮次；只在 running 置位与执行；不因队列满丢失；两次 tick 之间队列非空时至少执行一个队列条目 |
| INV-15 | `CheckAndKickObjects` 返回时，扫描到达各桶时已在其中、不属于本节点的对象都已登记关闭（之后创建的对象由 Init 的路由校验拒绝）；失败表不会向之后的准入遗留不属于本节点的记录（当时在表中的已删除；跨过环更新的 Init 即使随后写入，也会在自己封口时撤销） |
| INV-16 | 所有路径在 `-race` 下无报告（含 P5 的 bypass/halting 场景） |
| INV-17 | worker 从不向 manager 发送消息，manager 从不等待 worker；manager 退出后 worker 的生命周期不受影响 |
| INV-18 | manager 运行期间，同一个步骤（Init、任务、tick、BeginDestroy、等 bypass、Destroy）在两次观察之间持续达到 `StuckThreshold` 即计一次 `stuck_total`，同一步骤不重复计；持续时间不足时无论被探测多少次都不计；空闲、等名额、halting 等待不计；探测与 `TickDuration`、公开的 `Tick` 无关 |

---

## 17. 与 v1 / worker2 的取舍

**从 v1 继承**：每对象一 goroutine；两段式停止与「drain(nil) 兑现 stream 承诺」；Destroy 之后才摘除；bypass 窗口；
tick 分片；淘汰走与迁移相同的关闭路径；创建与插入原子。

**从 worker2 借鉴**：`internal/fifo` 变长队列；入队即「封口 + 恰好一次」的契约；按身份摘除；准入屏障在创建回调内复查；
`TryDispatch` 把已封口视为不存在；halting 逐项检查截止点；扫描式淘汰；Destroy 名额用信号量；惰性注册指标；`ObjectFactory` 为 nil 时 panic。

**刻意不同于 worker2**：

| worker2 | worker3 | 理由 |
|---------|---------|------|
| 每 worker 8 个原子量（closeReq、claim、killDestroy、phase、removed、pub、idleAdvice、lastActive） | 2 个（满队列提示、访问位，都只是提示）；一把 mailbox 锁 | 所有决定生命周期的跨 goroutine 交互都经过 mailbox |
| 三态 claim + 第二个 CAS 仲裁 Destroy | `exec` 字段在锁内交接 | 「谁持有执行权」只有一个答案 |
| 双 lane + 维护 lane 16 + 每状态不同的公平性规则 | 一条队列（业务 + 维护，维护条目不计容量）+ 三个标志，固定优先级 | 控制面全部是可合并的标志，没有容量、不会积压 |
| 拒绝态 worker：保留 goroutine、原地重新 Init、暂存首个任务、TTL 定时器 | 独立的失败表：不占 goroutine、不占 worker 表，到期后走普通创建 | 退避成为准入时的一次查表，不是生命周期的一个状态 |
| 淘汰建议标志 + worker 复核 + 每任务读时钟 | manager 在锁内确认空闲后直接置 close；访问位，热路径不读时钟 | 少一个标志；复核挪到置位的同一个临界区 |
| draining-bypass 状态（先等 bypass 再 BeginDestroy） | bypass 不读 halting；封口后、Destroy 前等 bypass | 少一个状态，也不需要原子量 |
| 进度等待 + 2× 停滞语义 + `MigrateWaitMax`（迁移仍阻塞 dispatcher） | 迁移不等待；只有 Stop 等待，按 `live` 计数判断进度 | dispatcher 事件循环不再被阻塞 |
| 不改 core/dispatcher，跨包能力用鸭子类型挂钩 | 显式改 `core` 接口 | 用户本就要求改 Tick 签名；显式接口更易读 |

---

## 18. 已知限制

- 正在执行的回调无法被抢占：卡住的业务任务、永不返回的 bypass 都会推迟正常关闭（可 Kill）；卡住的 Init / Destroy 无法解救；卡住的 Destroy 永久占一个名额。
  它们都由卡死探测报告（§4.7），但不会被自动处理。
- 回调不得调用 `runtime.Goexit`（例如在 worker goroutine 上执行 `t.FailNow`）：worker goroutine 会直接消失，对象留在 map 中无人执行。
- task 以 `err != nil` 被调用时不得阻塞：阻塞的回调会拖住同一批里排在它后面的错误完成（它们的调用方只能等自己的超时），并泄漏执行它的那个 goroutine；
  生命周期步骤不受影响（§4.3）。
- halting 期限到达后才到的 stream 消息、以及任何时候业务任务已满时的 stream 消息会被丢弃（C8）。
- Kill 下的业务状态竞争（§10.2）：被窃取的回调事后醒来、在途的 bypass 与 `Destroy(ForceKill)` 并发；被窃取的在途请求只能由调用方超时结束等待。
- 「Destroy 返回」只表示清理步骤已结束或已尝试，不代表远端锁一定已经释放（锁调用出错时只记日志，sweep_lock 后台重试）。
- **批量关闭与客户端重试预算**：关闭中的对象对 `Dispatch` 返回 `ErrHalting`，客户端默认重试 8 次、合计约 4.5s（C20）。迁移一批对象时，排在名额队列后面的对象
  交接时间是「排队位置 × Destroy 耗时 / `DestroyConcurrency`」，超过预算的请求会失败。v1 实际上不限制 Destroy 并发（P1），所以没有这个现象，
  代价是把存储与锁服务打满。`DestroyConcurrency` 需要按 Destroy 耗时与可接受的交接时间来定（§9）。
- 封口之后不再续锁；停机期间不再有新的续锁投递（§12.8）。封口后到 Destroy 结束的时间超过最后一次成功续锁后的剩余 TTL（默认配置 TTL 8h、周期 2h 时理想值约 6h；续锁排队或失败、大批量关闭的名额排队都会使它更短）时锁可能过期。
- 卡死的发现延迟通常是 1–2 个 `StuckThreshold`（manager 忙或分片事件被丢弃时更晚）；探测不覆盖停机扫描之后的收尾与窃取者的收尾（§4.7）。空闲时长的分辨率是一个 `EvictDuration`。
- 失败表没有上限：它的大小是退避期与保留窗口内失败过的不同 key 的数量，随机 key 需要在业务前侧拒绝（§8.4）。没有请求的记录最多在逻辑遗忘后约 10s 才被清扫。
- 退避与淘汰都是本节点的内存状态，迁移或重启后丢失（设计如此）。
- `EvictMaxObjects` 是软目标；迁移、停机、淘汰扫描是 O(N)，百万对象时单次约 0.1–0.2s，期间 manager 的其他事件（tick 与探测的分片）被推迟同样的时间。

---

## 19. 决定与待确认

**已确认**

| # | 结论 |
|---|------|
| Q1 / Q29 | 主动退出：`CloseObject(result)` 是一个包装结果的**进程内错误**，`nil` 表示「成功并关闭」（Q1 于 2026-11-06 确认语义；2026-11-10 确认不用 `ErrorInfo` 信封编码，§7） |
| Q2 | （2026-11-10）`CheckAndKickObjects` 不等待 Destroy 完成：控制标志不会丢，不需要等待与重试（§12.2） |
| Q3 | （2026-11-10）Kill 分两条路径：worker 被业务代码拖住时窃取并同步销毁，其他情况登记标志后返回。Kill 是留给线上运维的兜底手段（§10.3） |
| Q4 | （2026-11-10）函数命名 `CloseObject` / `DecodeCloseObject`，实现时写好注释 |
| Q6 | （2026-11-10）`Dispatcher.Destroy` 的关闭原因改为 `Requested` |
| Q10 | （2026-11-10）拦截器的所有返回路径还原结果（§7.3） |
| Q11 | （2026-11-10）先实现 worker3，**移除 worker2**；worker3 是否取代 `standards/worker`，由人工复审后确认（§13） |
| Q12 | （2026-11-10）顺带修复 C10：streamToken 绑定对象身份（§13） |
| Q13 | （2026-11-10）`Stop` 只建屏障并登记关闭；`WaitStop` 按进度等待 + 可选硬上限（§12.3） |
| Q14 | （2026-11-10，**否决了上一版的推荐**）Kill **不等**在途 bypass：Kill 是最后的兜底逻辑，不能被任务行为阻塞。kill 路径只关闭 bypass 准入；卡在 bypass-wait 的 worker 可以被窃取（§6.5、§10.2） |
| Q15 | （2026-11-06）Kill 的 Destroy **不占**名额；`DestroyConcurrency` 因此是「普通 Destroy」的上限（§9） |
| Q16 | （2026-11-10）失败表**不设上限**：随机 key 属于攻击流量，应在业务前侧拒绝；表因历史记录变大时由清扫定期重建归还内存；失败表只在 worker 不存在、准备新建时才查，不进入 `Dispatch` 的热路径（§8.3、§8.4） |
| Q17 | （2026-11-10）`Kick` / `Kill` 遇到退避中的 key：结束本次退避、保留连续次数（§8.4） |
| Q18 | （2026-11-10）阶段二的问题记入单独的 [open-issues.md](open-issues.md)，worker 重构完成后再讨论；其中与重构相关性高的提前处理（见下方 Q30） |
| Q19 | （2026-11-06）续锁的调度留在 dispatcher，经 `IterateShard` 投递、由 worker 串行执行，manager 循环不感知锁 TTL（§12.8） |
| Q20 | （2026-11-06）Init 退避策略由业务提供：框架记录连续失败次数，业务函数返回退避时长（§8.2） |
| Q23 | （2026-11-09）控制面全部是可合并的标志；控制任务队列删除（§4）。2026-11-10 起标志只有 kill / close / tick，淘汰建议并入 close（§12.6） |
| Q24 | （2026-11-09）`IterateShard`（含续锁）走普通队列，与业务任务 FIFO，不计入 `QueueSize`、不因满被拒（§4.1、§12.8） |
| Q25 | （2026-11-09）worker 不向 manager 发送任何消息：Destroy 名额是信号量（§9）、`WaitStop` 用 `allDone`（§12.3）；manager 在停机扫描完成后退出 |
| Q28 | （2026-11-10）卡死判定与 Tick 解耦：`StuckThreshold`（默认 10s），manager 周期性读取 worker 的进度计数；判定后**只打 Warn 与计数，不自动 Kill**——判断卡死是人的工作。日志带接口分类（哪个 RPC / 哪种 stream 回调 / tick / init / destroy，§4.7） |
| Q30 | （2026-11-10）按 Q18 判断后提前处理的两项：`BeginDestroy` 不再同步发送 HALTING（C9）；Connect 任务先确认 CONNECTED、后登记 stream（C15）。都只改 dispatcher（§6.5、§13，open-issues.md O1、O7） |
| Q27 | （2026-11-10）halting 开始即关闭 `Dispatch` 入口，只有 `TryDispatch`（stream 尾部消息、Disconnect）继续进入（§4.1）。受影响的用法：业务在回调里用 `Dispatch` 给同一个对象追加后续任务——halting 中会得到 `ErrHalting`，需要在 halting 中继续的后续工作应改用 `TryDispatch` |

| Q31 | （2026-11-11，实现期间用户提出）`CheckAndKickObjects` 的判断函数与 `IterateShard` 的回调都暴露完整的 `ObjectKey`（ns、routeKey、objectKey），让这两个入口能按 namespace / 对象筛选（§12.2、§13） |

**待确认**：无。设计层面的问题都已有结论；开始开发需要用户明确授权。

**内部选择，默认按推荐执行**（有异议再提）：Q5 默认值 `InitFailureWindow = 1m`，不设退避上限；Q7 淘汰不再使用 `internal/evictor`
（它仍被 streammgr 使用，不动它）；Q9 tick 的 `nowMilli` 取执行时刻；Q21 退避策略放在 `worker3.Config` 而不是 `core`；Q26 失败记录用独立的失败表（原 Q22 的 `Compute` 作废）；
扫描不分块；淘汰用访问位；关闭请求是原子量；worker 表用结构体 key。

**开发前与 `compare.md` §4 的同步**（2026-11-10，该文件是另一轮分析留给 worker3 的待办）：

| 项 | 结论 |
|----|------|
| W1 维护任务不让对象保持活跃 | 已覆盖：续锁经 `IterateShard` 进普通队列、不计容量、不置访问位（§4.1、§12.6、§12.8） |
| W2 淘汰记录跟实例走；bypass 计业务访问 | 前一半已覆盖（访问位在 worker 实例上，没有按 key 的外部记录）；后一半**采纳**：bypass 准入成功后计为活跃（§11、§12.6），原设计是不计 |
| W3 等关闭状态而不是逐条回执 | 已覆盖：关闭是可合并的标志，没有回执；`WaitStop` 等 `live`（§4.2、§12.3） |
| W4 按条件批量销毁并报告完成情况 | 可选能力，本次不做，记入 open-issues.md O15 |
| W5 锁 TTL 默认值改为 8h | 已同步：周期 2h、封口后的理想余量约 6h（§4.1、§12.8、§18） |

**实现中的调整**（2026-11-10 至 11-11；评审记录见 design-compare.md §21、progress.md）：

| 项 | 内容 |
|----|------|
| HALTING 发送 | 每条 stream 各一个发送 goroutine，互不等待；只有期限到达才记 `halting_timeout`，ctx 被取消（Kill）不记。接收结束信号的读取（`RecvDone()` / `Context()`）留在 `BeginDestroy` 的调用方 goroutine 上：自定义 stream 的访问器 panic 时由 worker 的 recover 接住，而不是在后台 goroutine 里让进程退出（§13） |
| `TryExecute` 的 panic | 不 recover，原样传播给调用方（与 v1 一致）。它只返回 nil（已执行）或 `ErrObjectNotExist`（未执行）；若把 panic 转成返回值，middleware 会把「执行中 panic」当成「未执行」而回落到 `Dispatch` 再执行一次 |
| 扫描 | 「快照后处理」，manager 循环复用缓冲（§12.1） |
| 失败表 | 重建用 `make` + 逐项拷贝；停机扫描后清空并关闭（§8.4） |
| 空闲停泊 | running 状态下只等 `notify` 一个 channel（单 channel 接收比多路 `select` 便宜）；halting 中才同时等 `done` 与期限 |
| 指标 | `objects_total` 的 `init_fail` 与 `backoff` 互斥，三种 `result` 之和等于 Init 次数（§15） |
| 接口 | Q31：`CheckAndKickObjects` / `IterateShard` 的回调带完整的 `ObjectKey` |
| 配置 | 2026-11-11 用户要求：`New(factory, overrides ...func(*Config))`，以 `Defaults()` 为起点依次应用覆盖函数，调用方只写想改的字段。`ObjectFactory` 移出 `Config` 成为必填参数；不再有「零值 = 默认值」的回填，必须为正的字段取值非法时 `New` panic；`StuckThreshold` 改为 `<= 0` 关闭，默认值由用户调为 30s；`StopStallTimeout` 默认 0 表示 `BeginDestroyTimeout + 10s`。§14 的字段表仍有效 |
| 基准 | findings.md P9。worker 层面「同一对象、64 个以上并发调用方」比 v1 慢约 25%（未达到 §14 的 15% 目标），端到端 RPC 基准中两者持平；其余各项优于 v1 |
