# worker3 findings：事实、验证与假设

> 工作缓存文件。记录分析 hive 得到的事实（附代码位置）、对用户需求描述的逐条验证、探针结果，
> 以及设计所依赖、需要在实现与测试阶段复核的假设。所有行号基于 2026-11-05 工作区（HEAD = `c088e11`）。
>
> 状态图例：✅ 已用代码/探针确认　⚠️ 部分属实或需要限定　❌ 不属实　🔁 设计依赖、实现时需复核

---

## A. 现状实现（standards/worker）已经满足的设计需要

这些是 v1 的正向设计，worker3 要继承：

| # | 设计需要 | v1 的做法 | 位置 |
|---|----------|-----------|------|
| A1 | 每对象串行执行 | 每对象一个 goroutine，`taskCh` 串行消费 | `standards/worker/worker.go:57-68`、`:132-145` |
| A2 | 两段式停止，给 stream 尾部消息留时间 | `ctlKick` → `BeginDestroy` → halting 中继续执行任务 → `haltingDone`/超时 → `drainTasks(nil)` 以 err=nil 执行尾部消息 → Destroy | `worker.go:113-130`、`:157-166` |
| A3 | 控制面不被业务背压阻塞 | control 与 task 两条 channel，`select` 同时读 | `worker.go:132-143`、`README.md §1` |
| A4 | 锁释放前不允许同 key 重建 | 正常路径先 `destroyManaged` 再 `removeWorker` | `worker.go:187-190` |
| A5 | bypass 有明确的准入窗口 | `ScopedWaitGroup`：`managed` 赋值后 `Begin`，cleanup 时 `End`+`Wait` 再 Destroy | `worker.go:93-95`、`:193-198` |
| A6 | Tick 摊平 | map 桶数 = 分片数，`internal/ticker` 合并唤醒 | `manager.go:164-188`、`internal/ticker/ticker.go:56-95` |
| A7 | 淘汰只给建议，走与迁移相同的关闭路径 | evictor 返回 key → `Kick(keys, IdleKick)` | `manager.go:212-225` |
| A8 | Init 失败时排队请求拿到真实错误 | `drainTasks(err)` | `worker.go:85-90` |
| A9 | 单个任务 panic 不影响 worker | `panicwrap.Do2` 包住每个 task | `worker.go:227` |
| A10 | 创建与 map 插入原子（迁移扫描无法从中间穿过） | `GetOrSetAndDo` 在同一把桶写锁内创建、插入、入队 | `manager.go:256-264`、`algo/container/concurrenthashmap/bucket.go:97-111` |
| A11 | Destroy 至多一次 | cleanup 与 Kill 用 `destroyClaimed` CAS 竞争 | `worker.go:204-206`、`manager.go:323-328` |
| A12 | 停机有界 | `batchClose` 至多 3 轮 + `verifyObjectsClosed` 约 13.5s 预算 | `manager.go:362-382`、`:490-538` |

---

## B. 用户需求 / 问题描述逐条验证

### B1 「每个 worker 串行完成所有任务；tick 进标准队列」⚠️ 现状只部分做到

| 任务 | v1 执行位置 | 是否串行 |
|------|-------------|----------|
| create（Init） | worker goroutine，`init()` | ✅ |
| destroy | worker goroutine（cleanup）；**Kill 时在调用方 goroutine** | ⚠️ Kill 例外 |
| rpc / stream（Connect/Handle/Disconnect） | `taskCh` | ✅ |
| tick | `ctlCh`（`ctlTick`） | ✅，但走控制队列 |
| kick | `ctlCh`（`ctlKick`），**满了就丢** | ⚠️ 可丢 |
| refresh | dispatcher 经 `IterateShard` 投进 **`taskCh`**；`ctlRefresh` 是死代码 | ⚠️ 受业务背压、被 LRU 计为活跃 |
| kill | 调用方 goroutine 直接 Destroy | ❌ 不串行 |
| bypass | 调用方 goroutine | 设计如此 |

证据：`worker.go:148-171`（`ctlRefresh` 分支为空）、`dispatcher/object_manager.go:194-208`（refresh 走 `IterateShard` 的 dispatch → `taskCh`）、
`manager.go:564-574`、`manager.go:321-335`（Kill）。

**tick 挤占控制队列（用户的动机）✅**：`ctlCh` 容量 16（`manager.go:582`），`tick()` / `kick()` 都是非阻塞发送、满了就丢
（`worker.go:269-282`）。worker 忙时 tick 会填满 `ctlCh`，随后的 kick 被**静默丢弃**——探针 P2 复现。

### B2 「分段停止以排空 stream 任务」✅ 已有，但有两个缺陷

- 机制存在（A2）。stream 的最后一个 Handle 在 `recvDone` 关闭前已经入队（`stream/server.go:250-266`，接收循环串行：
  先 `Handle`→`TryDispatch` 入队，再 `Recv` 拿到 EOF，再 `close(recvDone)`），所以「haltingDone 之后 drain」不丢尾部消息。
- **缺陷 1：halting 会被持续入队饿死** ✅。halting 分支先非阻塞取任务，只有队列空时才看 `haltingDone`（`worker.go:113-129`）；
  之后的 `drainTasks(nil)` 也会被持续入队无限延长。`BeginDestroyTimeout` 只约束 `haltingDone` 的 ctx，不约束 worker 何时离开 halting。
  探针 P3：`BeginDestroyTimeout=100ms`，持续 `TryDispatch` 1.5s 期间 Destroy 调用 0 次。
- **缺陷 2：halting 期间不读 `ctlCh`**，tick 与后续 kick 积压/丢弃，`kickWait` 每批白等 5s（`worker.go:113-130` 不 select `ctlCh`）。

### B3 「只能通过 manager kick 主动停止」✅

worker 内部没有任何自我关闭的通道：`core.Task` 无返回值（`core/worker.go:39`），`ObjectI.Tick` 无返回值（`core/object.go:99-103`），
`ManagedObjectI` 没有「请求关闭」的方法（`core/worker.go:59-76`）。唯一入口是 `Kick`（`manager.go:312-318`）或 `Dispatcher.Destroy`
（`dispatcher/dispatcher.go:254-262`，内部也是 Kick）。

### B4 「Init 失败导致频繁 Init」✅，且有放大

- Init 失败 → `drainTasks(err)` → 返回 → cleanup → `removeWorker`（`worker.go:85-90`、`:174-191`）。下一个请求立即新建 worker 再 Init，
  没有任何退避。
- **放大**：第一次 drain 之后、`removeWorker` 之前入队的请求在 cleanup 的第二次 drain 中拿到 `ErrObjectMoved`（可重试），
  客户端重试继续触发 Init。探针 P6：Init 固定 5ms 失败，8 个调用方循环 300ms → Init 52 次，业务错误 416 个，**`ErrObjectMoved` 182 个**。
- 逃逸到 worker recover 的 panic（工厂或自定义 `ManagedObjectI.Init`）只把 `success` 置 false，**不 drain、不记 init_fail**
  （`worker.go:76-82`），排队任务等到 cleanup 才以 `ErrObjectMoved` 完成。业务 `InitObject` 的 panic 已被
  `ObjectManager.initObject` 转成 error（`dispatcher/object_manager.go:350-359`），不在此列。
- `objectInit == nil` 时 `Occupy` 返回 `(nil, nil)`（`object_manager.go:252-254`），业务 `InitObject` 也可能返回 `(nil, nil)`；
  v1 都当作成功，task 拿到 `Object() == nil`。

### B5 「batch destroy 没有限制住并发；长尾阻塞整批」✅

- `kickWait` 的 `waitChan` 在 `handleControl(ctlKick)` 返回时就关闭（`worker.go:139-142`），而 `ctlKick` 只是调用 `BeginDestroy`
  并置 `halting=true`（`worker.go:157-166`）——**此时 Destroy 还没开始**。所以 `batchClose` 等到的是「开始 halting」，不是「销毁完成」，
  对 Destroy 并发度没有任何约束。探针 P1：`DestroyBatch=2`、20 个对象、Destroy 耗时 200ms → **Destroy 并发峰值 20**，Stop 约 500ms。
- 每批 `waitOnChans` 最多等 5s（`manager.go:412-424`），等的是本批最慢的 worker **处理 kick 消息**；卡在长任务里的 worker 拖住整批。
  批与批之间串行，后续对象无法补位。
- `verifyObjectsClosed` 再按固定预算轮询 map（`manager.go:490-538`）。

### B6 「worker kill 有严重 data race」✅

- `Kill` 在调用方 goroutine 执行 `closeBypass → closeControl → destroyManaged(ForceKill) → drainTasks`（`manager.go:321-335`），
  而 worker goroutine 可能仍在执行任务。
- **探针 P4b**（`-race`）：任务 A 在 worker goroutine 中 `RegisterStream`（写 `ManagedObject.streams`，`managed_object.go:107`），
  任务 B 阻塞；一个与 worker 没有同步关系的 goroutine（模拟运维 RPC）调用 `Kill` → `ManagedObject.Destroy` 读 `streams`
  （`managed_object.go:82`）→ **DATA RACE**。注意 A 是**已经结束**的任务：v1 的 Kill 与 worker 之间没有任何 happens-before 边，
  所以即使 worker 一直卡住（满足用户假设），框架状态也在竞争。
- Kill 发生在 Init 期间时，`w.managed` 的写（worker）与读（Kill）也无同步（`worker.go:93`、`:210`）。
- 若被 Kill 的任务之后醒来，worker 会继续走循环、处理 halting 等状态，并可能在已销毁的对象上执行 Disconnect 等任务。
- **用户假设的含义（重要）**：即使被 Kill 的回调「在 Kill 过程中不会醒来」，回调**在卡住之前**对业务对象的写与 Kill 线程中
  用户 `Destroy` 的读之间仍没有 happens-before，这类「业务状态」竞争是 Kill 危险契约的一部分，框架无法消除；
  框架能做到的是**自身状态**无竞争，且醒来的 worker 不再触碰任何状态。

### B7 「destroy 的 error/panic 只打日志是有意设计，需要修改注释」✅（注释确有误导，且日志缺失）

- `core.ObjectI.Destroy` 注释称「该方法必须是幂等的，因为可能会重试调用」（`core/object.go:93-94`，包注释 `:28` 同），
  但框架**从不重试** Destroy。
- `ManagedObject.Destroy` 用 `_ =` 丢弃用户 Destroy 的 error，且恒返回 nil（`managed_object.go:89-94`）——**没有任何日志**。
- v1 `destroyManaged` 的 recover 只执行 `_ = debug.Stack()`，**连日志都不打**（`worker.go:211-216`），也丢弃返回的 error。
- `ManagedObject.Destroy` 中 `ss.Close()` 没有逐项保护（`managed_object.go:82-84`），它 panic 会跳过用户 Destroy 与锁释放。

### B8 「bypass 与 halting 有 data race；ScopedWaitGroup 有 bug」⚠️ 前者属实，后者已在 HEAD 修复

- **bypass/halting 竞争 ✅**：`ManagedObject.halting` 是普通 bool（`managed_object.go:39`），worker goroutine 在 `BeginDestroy` 写它
  （`:123`）；bypass 路径 `tryBypass` 用 `WrapTaskWithHaltingCheck`（`middleware/server/delegate.go:151`）在**调用方 goroutine**
  读 `IsHalting()`（`managed_object.go:149`、`:158`），而 bypass 窗口要到 cleanup 才关闭。探针 P5（`-race`）复现：
  `managed_object.go:149` 读 vs `:123` 写。
- **ScopedWaitGroup ⚠️**：`c088e11`（2026-10-15）之前的版本有两个真实 bug，现已修复：
  1. `Done` 在锁外原子递减到 0，随后才加锁关闭 `drained`；其间新的 `Inc` 成功、`End` 后 `Wait` 创建 `drained`，
     旧 `Done` 拿到锁就把它关掉 → `Wait` 在第二个任务仍在运行时返回 nil。
  2. `End` 只在 `waitRun` 时生效；`End` 先于 `Begin` 时之后的 `Begin` 仍会打开窗口（v1：Init 期间被 Kill → Kill 的 `End` 无效 →
     Init 完成后 `Begin` → 已被销毁的对象重新接纳 bypass）。

  验证：把旧版 `waitgroup.go` 换进仓库副本，`lifecycle_regression_test.go` 的两个用例均失败（`Wait returned <nil> with second
  task unfinished`、`End before Begin must produce a closed empty group`）；HEAD 版本 `go test -race -count=3` 通过。
  **结论**：HEAD 的 ScopedWaitGroup 可以原样复用；用户的印象来自旧版本。

### B9 「manager 串行处理 tick/destroy/refresh/evict/hashring update」✅ 现状确实是多 goroutine 并发

v1 的管理面分散在至少三个并发执行者里：tick 调度 goroutine（`manager.go:164-188`）、淘汰调度 goroutine（`:191-209`）、
dispatcher 的 ObjectManager 事件循环（同步调用 `CheckAndKickObjects` / `Stop` / `IterateShard`，`object_manager.go:148-174`）。
`batchClose` 可以与 tick、淘汰同时操作同一批 worker，`kickWait` 还要用 recover 兜底「向 Kill 关闭的 ctlCh 发送」（`worker.go:289-295`）。

### B10 「利用串行假设消除锁」—— 设计目标，无需验证

### B11 「worker2 的变长队列」✅ 可复用

`internal/fifo`（工作区未提交，`?? internal/fifo/`）：首次 Push 才分配、倍增到 limit、排空时释放超过 retain 的数组、出队置零槽位，
100% 测试覆盖（worker2-dev.md）。worker2 实测每对象常驻内存约 5.1KiB，v1 约 15.5KiB（`worker2-dev.md §5`，2 万空闲对象）。

---

## C. 额外发现

| # | 发现 | 位置 | 影响 |
|---|------|------|------|
| C1 | `CheckAndKickObjects` 在 ObjectManager 事件循环中**同步**执行，v1 会阻塞最多约 13.5s+；期间不派发续锁、不响应 `ctx.Done`（注册失效时的隔离被推迟） | `object_manager.go:160-168`、`manager.go:338-358` | 迁移期间控制面停摆 |
| C2 | Stop 准入竞态：`Dispatch` 的 `closed` 检查在桶锁之外，Stop 扫描后仍可能创建对象；stateless 模式没有 FakeRing 兜底 | `manager.go:247-264`、`object_manager.go:211-215` | 停机后残留未销毁对象 |
| C3 | `removeWorker` 按 key 无条件删除，不校验身份 | `manager.go:590-594` | 旧 worker 收尾可能误删同 key 新 worker（当前路径下需要 Kill 交错才触发） |
| C4 | `IterateShard` 的 dispatch 闭包捕获 `*Worker`，被保存到回调之外仍可投递 | `manager.go:564-574` | 向已退出 worker 投递 → 任务丢失 |
| C5 | evictor 是全局互斥锁的 LRU，每个任务执行前 `evAdd`；refresh 任务也被计为活跃 | `internal/evictor/evictor.go:69-84`、`worker.go:223-226` | 热点锁；空闲判定偏差 |
| C6 | `WaitStop` 只等调度 goroutine，不等 worker 退出 | `manager.go:541-543`、`provider/worker.go:50-51` | 注释与行为不符 |
| C7 | `closeReasonToLabel` 默认值落到 `force_kill`；`Dispatcher.Destroy` 借用 `ForceKill` 作为优雅关闭的原因 | `worker.go:240-242`、`dispatcher.go:258` | 指标与业务 reason 混淆 |
| C8 | stream `Handle` 经 `TryDispatch` 投递，队列满时返回 `ErrObjectBusy`，**消息被丢弃**（仅 Warn） | `dispatcher/stream_connector.go:71-84` | 与「发送成功即被处理」的承诺冲突；worker3 不改变，列为已知限制 |
| C9 | `BeginDestroy` 同步逐个调用 `ss.Halting()`（gRPC Send，受流控影响可能阻塞），不受 `BeginDestroyTimeout` 约束（review-1103 的 M2） | `managed_object.go:131-134`、`stream/server.go:141-148` | halting 上界依赖它；worker3 不解决，列为已知限制 |
| C10 | streamToken 只按 key 投递：对象销毁并重建后，旧连接迟到的 Handle/Disconnect 会在**新** worker 中调用旧对象的 handler（review-1103 的 M1） | `stream_connector.go:22-26`、`:75`、`:94` | worker3 无法区分代次；建议 dispatcher 侧顺带修复（待确认） |
| C11 | `ObjectInitI.InitObject` 没有 ctx，卡住的 Init 无法取消，Kill 也无法接管（R2） | `core/object.go:70-75` | 已知限制 |
| C12 | 框架从不调用 `WorkerManagerI.Tick` 与 `Count`（只有标准实现自己的调度器与 benchmark 调用 Tick） | grep `wm\.` | 接口偏宽，worker3 保留但不依赖 |
| C13 | 客户端重试拦截器不读取 `RetryInfo.RetryDelay`，`Unavailable + RetryInfo` 一律按 50ms 起指数退避重试，最多 8 次 | `middleware/client/retry.go:39-60` | 退避错误若带 RetryInfo 会被客户端立即重试（但服务端在退避期内快速失败，代价很低） |

以下 C14–C19 由 codex 独立设计发现，Claude 已逐条核对代码：

| # | 发现 | 位置 | 影响 |
|---|------|------|------|
| C14 | v1 Kill **先摘除 map 再 Destroy**：旧 Destroy 被阻塞时，同 key 新 worker 已经 Init 并执行任务（codex 探针复现）；新实例 self-repair 拿到同一个 holder 的锁，随后旧 Destroy 的 Release 会删掉它 | `standards/worker/manager.go:321-335` | 违反「锁释放前不重建」；worker3 的 Kill 在 Destroy 返回后才摘除 |
| C15 | CONNECTED 由 server 在 `connector.Connect` **返回之后**自动发送，而 Connect task 一结束 worker 就可能处理关闭并在 BeginDestroy 中先发 HALTING；客户端丢弃 CONNECTED 之前的所有消息，HALTING 随之丢失，客户端不会 CloseSend，halting 只能等到期限 | `stream/server.go:241-244`、`stream/README.md §2` | stream 层问题，worker3 无法修；列入阶段二 |
| C16 | 接收循环在 EOF 后 `cf()`，`Server.Stream` 随即返回、RPC 结束；之后 worker 处理尾部消息时调用 `ss.Send` 回复会失败 | `stream/server.go:257-268` | 「尾部消息被处理」成立，「尾部消息的回复能送达」不成立；stream 层问题 |
| C17 | `batchClose` 在**整个桶**遍历完后才检查批大小，单个桶内的 worker 可以一次超过 `DestroyBatch` | `standards/worker/manager.go:391-412` | 补充 B5 |
| C18 | `WorkerKey()` 用 `ns + ":" + objectKey` 拼接，ns 或 objectKey 含 `:` 时不同对象可能得到相同 key（`a:b`+`c` 与 `a`+`b:c`）；`Kick(keys []string)` 也以此字符串为参数 | `core/worker.go:20-24` | 需约束 ns 不含 `:`，或改用结构体 key |
| C19 | 文档过时：根 `README.md §5` 仍写「`Unavailable` 一律可重试」（实际需要 `RetryInfo`，`core/error.go:79-97`）；`standards/worker/README.md §2` 仍写 End-before-Begin 是 no-op（`c088e11` 后已是终态） | `README.md:281-283`、`standards/worker/README.md:84-85` | 随 worker3 落地一并修正 |

以下 C20–C22 为 2026-11-10 接手评审时补充：

| # | 发现 | 位置 | 影响 |
|---|------|------|------|
| C20 | 客户端重试预算：默认 `MaxAttempts = 8`、`InitialBackoff = 50ms`，退避为 `min(50ms × 2^i, 1s)`，合计 50+100+200+400+800+1000×3 ≈ **4.55s**（不含每次调用自身的耗时） | `middleware/client/retry.go:31-61` | 关闭中的对象对 `Dispatch` 返回 `ErrHalting`；对象从开始关闭到锁释放超过这个预算时，客户端请求失败。限制 Destroy 并发后，批量迁移的名额排队会触及它（design.md §18） |
| C21 | cast 在 halting 中被静默丢弃：`dispatchRequestCast` 入队成功后向客户端返回 `ErrCast`（视为成功），任务执行时被 `WrapTaskWithHaltingCheck` 换成 `ErrHalting` 并直接返回 | `middleware/server/delegate.go:114-120`、`:216-221` | 入口两级关闭后，halting 中到达的 cast 在入队时就得到 `ErrHalting`；halting 之前已入队的仍会被丢弃（不变） |
| C22 | v1 每次 `Dispatch` / `TryDispatch` / `TryExecute` 都执行一次 `ns + ":" + objectKey` 的字符串拼接来构造 map key | `standards/worker/manager.go:242-244`、`core/worker.go:22-24` | 热路径上的一次拼接（较长的 key 会分配）；worker3 用结构体 key 避免，同时消除 C18 的歧义 |

---

## D. 设计依赖的外部事实（🔁 实现与测试阶段复核）

| # | 事实 | 位置 |
|---|------|------|
| D1 | 环更新时 dispatcher **先** `om.hash.Store(newRing)` **再**调用 `CheckAndKickObjects` | `object_manager.go:164-168` |
| D2 | `Occupy` 在开始时取一次环快照做路由检查；读到旧环的 Occupy 可能在换环之后才完成 | `object_manager.go:271-288` |
| D3 | 停机时 dispatcher 先装 FakeRing 再同步调用 `wm.Stop()`；stateless 模式直接 `wm.Stop()` | `object_manager.go:150-157`、`:211-215` |
| D4 | `ConcurrentHashMap.GetOrSetAndDo` 在同一把桶写锁内完成查找/创建/使用；`IterateBucket` 持桶读锁；回调内不得调用 map 方法 | `bucket.go:97-111`、`:158-167`、`hashmap.go:46-52` |
| D5 | holder 在节点运行期内稳定，同节点 self-repair 分支会直接重新获得自己持有的锁 → **锁释放前同 key 不能在本节点重建** | `object_manager.go:21-27`、`:308-317` |
| D6 | Redis 锁 `Refresh` 对缺失 key 返回 `(false, nil)`，`Release` 对缺失 key 返回 true | `standards/lock/redis.go`（review-1103 §0.2） |
| D7 | gRPC `status.FromError` 支持被 `%w` 包装的 status 错误（code/details 保留）；`status.Convert` 对非 status 错误给出 `codes.Unknown` | `$GOMODCACHE/google.golang.org/grpc@v1.79.3/status/status.go`（review-1103 §0.2，待复核） |
| D8 | stream 接收循环：Handle 入队先于 `close(recvDone)`，`close(recvDone)` 先于 ctx 取消，Disconnect 在 ctx 取消之后 | `stream/server.go:250-268` |
| D9 | ObjectManager 事件循环是 `IterateShard`（续锁）、`CheckAndKickObjects`、`Stop` 的唯一调用者，三者天然串行 | `object_manager.go:133-175` |
| D10 | hashring `updateChan` 容量 1 + doLast 合并：最新环最终不丢，但消费到的不一定只有最新环 | `hashring/hashring.go:228-262` |
| D11 | 被流控阻塞的服务端 `SendMsg` 在该 stream 结束时返回错误：`http2Server.write` 在 `writeQuota.get` 上等待，`get` 同时等 stream 的 done。`Destroy` → `ss.Close()`（只取消派生 ctx）→ `Server.Stream` 的 RPC goroutine 走到 `<-ctx.Done()` 后返回 → RPC 结束 → 后台发送 HALTING 的 goroutine 解除阻塞。这条链要求 RPC goroutine 没有卡在自动发送 CONNECTED 上（它与 HALTING 共用发送锁），所以 Connect 任务必须先确认、后登记（open-issues.md O1、O7；实现时用真实 gRPC 流控场景复核） | `$GOMODCACHE/google.golang.org/grpc@v1.79.3/internal/transport/flowcontrol.go:54-66`、`http2_server.go:1157-1159` |

---

## E. 探针记录

探针跑在仓库副本（`rsync` 到 scratchpad）中，**未改动工作区**。复现方法：在副本的 `standards/worker/` 下建 `probe_test.go`（`package worker_test`），
用自定义 `ManagedObjectI` 或 stateless dispatcher + v1 worker 构造场景。

| 探针 | 场景 | 结果 |
|------|------|------|
| P1 | `DestroyBatch=2`，20 个对象，Destroy 睡 200ms，Stop | Destroy 并发峰值 **20**，Stop 约 501ms |
| P2 | worker 卡在任务中，`Tick` 20 次填满 `ctlCh`，再 `Kick` | 放行任务 500ms 后 `Exist=true`、Destroy 0 次（**kick 丢失**） |
| P3 | BeginDestroy 50ms 后完成、`BeginDestroyTimeout=100ms`，持续 `TryDispatch` 1ms 任务后 Kick | 1.5s 内 Destroy 0 次（halting 饿死）；停止流量后仍需排空约 1000 个积压任务 |
| P4b | 任务 A `RegisterStream`、任务 B 阻塞；无同步关系的 goroutine `Kill` | `-race`：`managed_object.go:82`（Kill 中 Destroy 读）vs `:107`（worker 写）DATA RACE |
| P5 | stateless dispatcher，循环 `TryExecute(WrapTaskWithHaltingCheck)` 同时 `Destroy` | `-race`：`managed_object.go:149` 读 vs `:123` 写 DATA RACE |
| P6 | Init 5ms 后失败，8 个调用方循环 Dispatch 300ms | Init 52 次；业务错误 416；`ErrObjectMoved` 182 |
| P7 | 旧版 ScopedWaitGroup 跑 `lifecycle_regression_test.go` | 两个用例失败；HEAD 版通过 |
| P8 | mailbox 微基准（2026-11-09，darwin/arm64 10 核，go1.26.4，scratchpad 独立模块 `mbbench`，空任务）：v1 式 `chan(1024)` vs「mutex + 队列 + cap-1 notify」 | 空闲对象堆内存：chan **10.2 KB/对象**，mailbox **≈320 B/对象**（栈相同，≈2 KB）。PingPong（空闲唤醒）：两者相同（1 核 ≈250 ns，8 核 ≈420 ns）。FanOut（1 万对象随机投递）：mailbox 与 chan 持平或更快（8 核均 ≈65 ns）。热点对象闭环（P 个调用方各自等回复，RPC 形态，8 核）：chan 370–790 ns，mailbox 370–880 ns，差距 ≤ 15%。热点对象过载（队列满时紧密重试，8 核）：朴素 mailbox 比 chan 慢 3–5 倍（870–1500 vs 260–350 ns）——满队列时 chan 能无锁快速失败，而 mailbox 的失败重试与消费者抢锁；加入「原子长度提示无锁快速失败 + 每任务一次加锁（回调后检查与取下一项合并）+ 仅在 worker 空闲时 notify」后为 290–530 ns（8 生产者持平，64 生产者约 1.7 倍） |

P4（Kill 由与 worker 已同步过的测试 goroutine 调用）**不**报竞争：`Process` 的完成信号把 worker 的写传递给了调用方。
这说明 v1 Kill 的竞争取决于调用方与 worker 之间有没有偶然的同步，测试时必须用「未同步的 goroutine」构造。

---

## P9 实现后的基准（2026-11-11，darwin/arm64，Apple M5，10 核；Linux 目标机上需复测）

worker 层面（`standards/worker3/bench_test.go`，经 `provider.WorkerManagerI` 对比，不经过 gRPC 与 dispatcher）。worker2 的数据是移除它之前跑出的基线。

| 基准 | v1（`standards/worker`） | worker2 | worker3 | 结论 |
|------|--------------------------|---------|---------|------|
| 空闲唤醒（发一个、等结果） | 738 ns，2 次分配 | 771 ns，1 次分配 | 660 ns，0 次分配 | 优于 v1 |
| 热点对象闭环 P=1 | 739 ns | 772 ns | 697 ns | 优于 v1 |
| 热点对象闭环 P=8 | 791 ns | 804 ns | 871 ns | 慢 10% |
| 热点对象闭环 P=64 | 815 ns | 777 ns | 1020 ns | **慢 25%，未达到 15% 的目标** |
| 热点对象闭环 P=512 | 800 ns | 768 ns | 1014 ns | 同上 |
| 热点对象过载 P=8（每次尝试） | 538 ns | 413 ns | 242 ns | 快 2.2 倍 |
| 热点对象过载 P=64 | 529 ns | 407 ns | 187 ns | 快 2.8 倍 |
| 1 万对象随机投递 | 145 ns，2 次分配 | 157 ns，1 次分配 | 65 ns，0 次分配 | 快 2.2 倍 |
| 每个空闲对象的堆 / 栈 | 10911 B / 4098 B | 999 B / 4098 B | 894 B / 3683 B | 堆约为 v1 的 1/12（目标 ≤ 1 KiB） |
| 关闭 2 万对象 | 343 ms | 32.5 ms | 20.5 ms | 不慢于 worker2 |
| 迁移扫描 1 万 / 10 万对象 | 0.44 ms / 7.3 ms | 0.15 ms / 4.1 ms | 0.39 ms / 7.3 ms | 与 v1 持平；按此外推百万对象约 73 ms |
| 开启淘汰 / 失败表 1 万条时对已有对象的投递 | — | — | 与默认配置相同（696 ns） | 热路径不受影响 |

端到端（`tests/benchmark`，真实 gRPC + dispatcher，`HIVE_TEST_WORKER` 切换实现，benchtime 2s）：

| 基准 | v1 | worker3 |
|------|----|---------|
| `DispatchOnly` | 476 ns，4 次分配 | 427 ns，2 次分配 |
| `DispatchParallel` | 232 ns | 159 ns |
| `ObjectCreationAndDestroy` | 1.51 ms | 1.48 ms |
| `RPCSameObject` | 41.2 µs | 41.5 µs |
| `RPCDifferentObjects` | 59.4 µs | 43.9 µs |
| `RPCParallel` | 15.8 µs | 12.2 µs |
| `RPCConcurrencySingleObject` | 12.5 µs | 12.5 µs |

关于「热点对象闭环 P ≥ 64」的差距：CPU profile 显示两种实现的时间都花在线程的睡眠与唤醒上（`pthread_cond_wait` / `pthread_cond_signal` / `usleep`），
worker3 的每次操作消耗的 CPU 时间与 v1 相当（约 3.5 µs 对 3.7 µs），差的是墙上时间：大量生产者争用 mailbox 锁时 `sync.Mutex` 会让 goroutine 停泊，
而 v1 的 channel 用的是运行时内部的自旋锁。差值约 200 ns / 次，在端到端的 RPC（约 12 µs / 次）里看不出来（上表最后一行）。
要在 worker 层面抹平它，需要让消费者批量取任务或改用无锁队列，都会动到「每次只取一项、执行权在锁内交接」这条 Kill 所依赖的规则，没有做。
