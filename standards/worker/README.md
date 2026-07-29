# standards/worker 设计

`standards/worker` 是 `provider.WorkerManagerI` 的标准实现：它为每个对象持有一个 goroutine，
把外部并发投递的 task 转换成**该对象内部严格串行**的执行序列，并负责对象的创建、Tick、淘汰与销毁。

本文说明**为什么这么设计**。各 API 的语义、参数与调用约束见代码注释（`go doc`）。

---

## 1. 核心模型：每对象一 goroutine，两条通路

```
                          Manager
        ConcurrentHashMap[StrKey, *Worker]   (HashMax buckets)
                             │
            ┌────────────────┴────────────────┐
            ▼                                 ▼
      ┌───────────────────┐            ┌───────────────────┐
      │     Worker A      │  business  │     Worker B      │
      │ taskCh  cap=1024  │  ───────►  │ taskCh  cap=1024  │
      │ ctlCh   cap=16    │  control   │ ctlCh   cap=16    │
      │ goroutine: loop() │  ───────►  │ goroutine: loop() │
      └───────────────────┘            └───────────────────┘
```

worker key 是 `ObjectKey.WorkerKey()`（`namespace:objectKey`），map 的桶数就是 `HashMax`——
这同时是 Tick 的分片数。两者共用一套分片是刻意的：`Tick(shard)` 直接落到 `IterateBucket(shard)`，
不需要额外的索引结构。

**为什么 control 与 task 分开走两个 channel**：

1. `taskCh` 是会被打满的（满则 `Dispatch` 返回 `ErrObjectBusy`）。若 kick 也排在 task 队列里，
   一个被请求打爆的对象将**永远无法被迁移、淘汰或停机**——恰恰是最需要把它踢掉的时候。
2. 关闭语义要求"停止接收新任务"这件事本身能被立刻观察到，排在队尾就失去意义。
3. 两者失败语义不同：task 投递失败要回 `ErrObjectBusy` 让 client 重试；control 投递失败只能静默跳过（§6）。

`processOnce` 用单个 `select` 同时读两个 channel，Go 的随机化保证控制消息不会被高频 task 饿死。

---

## 2. worker 生命周期状态机

```
   newWorker()  ──►  go loop()  ──►  init()
                                       │
              fail ┌────────────────────┴──────────────────┐ ok
                   ▼                                       ▼
          drainTasks(err)                          bypass.Begin()
          record init_fail                  (after w.managed is assigned)
                   │                                       │
                   │                     ┌────► processOnce() ◄────┐
                   │                     │        │        │       │
                   │                     │     taskCh    ctlCh     │
                   │                     │        │        │       │
                   │                     │    runTask   ctlTick /  │
                   │                     └────────┘    ctlRefresh ─┘
                   │                                     │
                   │                                  ctlKick
                   │                                     ▼
                   │            BeginDestroy(ctx, BeginDestroyTimeout)
                   │                      halting = true
                   │                                     │
                   │        ready task first (non-blocking select), loop
                   │                                     │
                   │              haltingDone or ctx timeout
                   │                                     ▼
                   │                            drainTasks(nil)
                   └──────────────────┬──────────────────┘
                                      ▼
                                  cleanup()             (deferred in loop)
                                      │
                            claimDestroy() ?
                 no ─────────────────┴───────────────── yes
                  ▼                                      ▼
       drainTasks(ErrObjectMoved)          bypass.End() + bypass.Wait()
       (Kill owns the destroy)             managed.Destroy(reason)
                                           manager.removeWorker(key)
                                           drainTasks(ErrObjectMoved)
```

**init 失败先回错再退出**：`drainTasks(err)` 把失败原因交给**已经入队**的 task——
它们背后是正在等待的 RPC，静默丢弃只会让调用方等到超时。随后 worker 直接 return，
`loop` 的 defer 仍会执行 `cleanup`，把这个失败的 worker 从 map 摘掉，下次 `Dispatch` 重新创建。
此时 `bypass` 从未 `Begin` 过，`End()` 是 no-op、`Wait()` 返回 `ErrWaitNotEnded`——
这正是 `closeBypassAndWait` 单独放过该错误而不告警的原因。

---

## 3. 两段式关闭在 worker 侧

`ctlKick` **不立即停止 worker**：它调用 `managed.BeginDestroy(ctx)` 拿到 done channel，
置 `halting = true` 后继续循环。对象由此进入一个"只出不进"的窗口——新请求被 `ErrHalting` 拒绝
（由 `ManagedObject` 负责），但**已经在队列里的消息继续被执行**，窗口上界是 `BeginDestroyTimeout`。

halting 阶段的 select 写成两段：

```
   select { case task := <-taskCh: run; return }   // non-blocking, ready task wins
   default:

   select {
   case task := <-taskCh:   run
   case <-haltingDone:      drainTasks(nil); stop
   }
```

先做一次**非阻塞** select 的原因：`taskCh` 里还有消息、`haltingDone` 又恰好同时就绪时，
单个 select 会在两者之间随机选择。虽然随后的 `drainTasks(nil)` 仍会执行掉队尾消息，
但两段写法让"有 task 就先执行"成为确定行为，不依赖调度随机性。

`drainTasks(nil)` 而不是 `drainTasks(ErrObjectMoved)`：此刻对象仍然完好、锁仍然持有，
把尾部消息以 `err=nil` 正常执行掉，才对得起 stream 的"发送成功即被处理"承诺
（根 [README.md](../../README.md) §4.4）。真正该回 `ErrObjectMoved` 的是 cleanup 阶段
**新到达**的 task——那时对象已经销毁。

---

## 4. 销毁权的唯一性

`Destroy` 只能执行一次（它会释放分布式锁，重复释放会误删接管者的锁），
但有两条路径触发它：worker 自己的 `cleanup()`，以及外部的 `Manager.Kill()`。
两者用 `destroyClaimed` 的 CAS 竞争：

- `Kill` 走 `LoadAndDeleteIf(key, claimDestroy)`——**抢到销毁权才从 map 摘除 worker**；
  抢不到说明 cleanup 已在收尾，Kill 直接返回。
- 抢到后 Kill 负责 `closeBypass` → `closeControl` → `destroyManaged(ForceKill)` → `drainTasks`。
  被关闭的 `ctlCh` 让 `processOnce` 读到 `ok == false` 并退出，它的 cleanup 此时
  `claimDestroy()` 失败，于是只排空队列后返回。

注意 `Kill` 只 `bypass.End()` 而**不 Wait**：它是"对象卡死时的最后手段"，
调用方已接受绕过串行生命周期的风险，再去等一个可能永不返回的 bypass 调用没有意义。
正常路径（cleanup）则一定会 Wait。

---

## 5. bypass 窗口：TryExecute 的安全边界

`TryExecute` 让 bypass 方法在**调用方 goroutine** 里直接读对象，绕过队列。
`syncx.ScopedWaitGroup` 把它约束在一个有明确起止的窗口内：

- `Begin()` 在 `init` 里、**`w.managed` 赋值之后**调用。顺序是必须的：
  `ScopedWaitGroup` 内部的互斥锁为 `managed` 的写入与 `Do` 里的读取建立了 happens-before，
  否则 `TryExecute` 可能读到还没写完的 `managed`。
- `Manager.TryExecute` 先在 map 桶锁内取出 `*Worker` 指针，**出锁后**再进 `bypass.Do`——
  `concurrenthashmap` 明确要求回调短、不可重入。
- `cleanup` 先 `End()` 再 `Wait()`：End 之后 `Do` 一律返回 false（调用方收到 `ErrObjectNotExist`），
  Wait 保证**已被接受**的调用全部执行完毕，然后才 `Destroy`。
  "对象被销毁时还有人在读它"这个窗口由此被彻底关闭。

窗口之外（init 之前、Destroy 之后）的 `TryExecute` 一律返回 `ErrObjectNotExist`，
上层回落到普通 `Dispatch` 路径。

---

## 6. Tick 分片与"可以丢"的控制消息

`TickDuration > 0` 时启动一个调度 goroutine，由 `internal/ticker` 产出分片号：
一个 `TickDuration` 周期内 `0 .. HashMax-1` 各出现一次，`shard == 0` 时 `tickRound++`。
业务因此拿到单调递增的轮次，可以做"每 N 轮存一次盘"这类逻辑。

ticker 不是朴素的 `TickDuration / HashMax` 定时器：分片间隔小于 1s 时，
它会把若干分片合并到一次定时器唤醒（约 2s 的工作量为一批），避免几百个分片带来高频唤醒；
一轮走完的总时长仍是 `TickDuration`。

`tick()` 和 `kick()` 都是**非阻塞发送，`ctlCh` 满就丢弃**。可以丢的理由：

- 容量 16 的 `ctlCh` 已满，意味着 worker 正卡在某个 task 里，多排一条不会更快执行；
  而这两个调用点（ticker goroutine、evictor / 迁移检查）**绝不能被单个卡死的对象阻塞**。
- 丢一次 tick 只是少一次周期回调，下一轮会补上，且 `Tick` 带 round 与 nowMilli，业务能感知跳变。
- 丢一次 kick 由上层重试兜底：evictor 下一轮给出同一批 key，`CheckAndKickObjects` / `Stop`
  重试最多 3 轮，`batchClose` 还能从 `kickWait` 的返回值感知失败并记日志。

---

## 7. LRU 淘汰：evictor 只给建议

`internal/evictor` 维护一份"最近访问"链表，`Add` 在两处触发：新对象创建时（`Dispatch`），
以及每次成功执行 task 时（`runTask`，仅 `err == nil`）。它**不持有 worker，也不销毁任何东西**——
`Eviction()` 只返回一批建议淘汰的 key，实际淘汰仍走 `Kick(keys, core.IdleKick)`，
与迁移、停机完全同一条路径。这样淘汰不需要理解两段式关闭，也不会绕开锁的释放。

仅当 `EvictMaxObjects > 0` 或 `EvictMaxIdleTime > 0` 时才创建 evictor：两个上限都为 0 时它做不出
任何淘汰决策，却要为每次 task 付出一次加锁和链表移动。淘汰调度 goroutine 还额外要求 `EvictDuration > 0`。

---

## 8. 批量关闭与 verify 的预算

`CheckAndKickObjects`（迁移）与 `Stop`（停机）共用 `batchClose`：按桶遍历，
凑够 `DestroyBatch` 个 `kickWait` 返回的 channel 就等一批，单批上限 5s。
分批是为了限制同时进入销毁的对象数——它们会并发访问锁服务释放锁，一次放开全部会打爆下游。
外层再套最多 3 轮，覆盖上一轮因 `ctlCh` 满而漏掉的 worker。

**`batchClose` 返回时对象并没有真的销毁完**：`kickWait` 的 waitChan 在 `handleControl`
处理完 `ctlKick` 的那一刻就关闭，此时 worker 才刚进入 halting。
这正是 `verifyObjectsClosed` 存在的理由——它轮询 map 直到目标 worker 全部消失。

```
verifyAttempts = (BeginDestroyTimeout + verifyMargin) / verifyInterval + 2
               = (3s + 10s) / 500ms + 2 = 28          // ~13.5s wall clock
```

`BeginDestroyTimeout` 那一段覆盖 halting 窗口本身，`verifyMargin` 那一段留给**离开 halting 之后**
的 cleanup——`Destroy` 要关闭 stream、跑用户回调、再向锁服务发一次 `Release`。
预算不足就会在锁还没放掉时提前返回，让"map 已空"不再等价于"锁已释放"。
超时只记 Warn 不阻塞停机：兜底是锁 TTL 与对端的接管逻辑。

`kickWait` 里的 `recover` 是给 `Kill` 兜底：`Kill` 会 `close(ctlCh)`，
而 `batchClose` 可能正好在同一时刻向它发送，向已关闭的 channel 发送会 panic。
这里把它当作"worker 繁忙"处理（`ok=false`）——语义上正确，那个 worker 确实已在别处被销毁。

---

## 9. 默认值与来源

| 配置 | 默认值 | 来源常量 | 说明 |
|------|--------|----------|------|
| `QueueSize` | 1024 | `defaultQueueSize` | `taskCh` 容量，满则 `Dispatch` 返回 `ErrObjectBusy` |
| `DestroyBatch` | 64 | `defaultDestroyBatch` | `batchClose` 每批等待的 worker 数 |
| `HashMax` | 377 | `defaultHashMax` | map 桶数，同时是 Tick 分片数 |
| `EvictBatch` | 64 | `DefaultConfig()` / `New()` | 单轮淘汰上限 |
| `BeginDestroyTimeout` | **3s** | `defaultBeginDestroyTimeout` | halting 窗口上界 |
| `TickDuration` / `EvictDuration` / `EvictMaxObjects` / `EvictMaxIdleTime` | 0（关闭） | `DefaultConfig()` | 需显式开启 |
| `ctlCh` 容量 | 16 | `newWorker` | 不可配 |
| 单批等待上限 | 5s | `batchClose` | 不可配 |
| `verifyInterval` / `verifyMargin` | 500ms / 10s | 同名常量 | 不可配 |

> `Config.BeginDestroyTimeout` 的字段注释写的是 "Default: 5s"，与
> `defaultBeginDestroyTimeout = 3 * time.Second` 不符，**以常量为准**。

本包导出的 Metrics 见根 [README.md](../../README.md) §6.2。
