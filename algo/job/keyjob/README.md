# keyjob 设计

`keyjob` 提供按键串行的任务队列：同一个 key 的任务严格 FIFO 且互不重叠，
不同 key 之间可以并发，整体并发度封顶在 `MaxWorkers`。

本文说明**为什么这么设计**，API 语义见代码注释（`go doc`）。

---

## 1. 边界：为什么不是"每个 key 一把锁"

同 key 串行有三种常见做法，各自的代价决定了本包的形状：

| 做法 | 代价 |
|------|------|
| 每个 key 一个常驻 goroutine | goroutine 数 = 活跃 key 数，key 上百万时不可行 |
| 每个 key 一把 mutex（见 `internal/keylock`） | 等锁的任务**占着执行者不干活**，池被慢 key 堵死 |
| 单调度器 + 令牌（本包） | 多一次调度器跳转，换来"等待中的 key 不消耗任何执行资源" |

关键差别在第二行：keylock 那种方案里，一个热点 key 会让 N 个 worker 全部阻塞在同一把锁上，
池的有效并发退化为 1。keyjob 让**没轮到的 key 根本不进入执行阶段**，执行资源永远只分配给
此刻真正可跑的任务。代价是所有派发都要经过一个 channel 汇聚到调度器。

需要按 key 互斥但不需要排队（调用方自己愿意阻塞等待）时，用 `internal/keylock` 更直接；
完全不需要按 key 串行时用外部库 `github.com/bytedance/gopkg/util/gopool` 更轻。

## 2. 核心机制：每个 key 一个令牌

调度器是一个独立 goroutine，独占三份状态：`activeKeys`（key → 该 key 的任务链表）、
`readyKeys`（可立即调度的 key，FIFO）、`workerRemain`（剩余并发额度）。
**这三份状态没有任何锁** —— 它们只被调度器 goroutine 读写，这是本包所有并发正确性的根基。

串行性由一个不变量保证：**每个活跃 key 在系统中恰好有一个令牌**，它要么排在 `readyKeys` 里，
要么被某个正在执行的任务持有。

```
                    Dispatch (any goroutine)
                              │  taskCh (buffered, WithQueueSize)
                              ▼
        ┌───────────────── scheduler goroutine ─────────────────┐
        │  activeKeys: k1 -> [t,t]   k2 -> [t]   k3 -> []       │
        │  readyKeys : [k1, k2]      workerRemain: 2            │
        └───────────────────────────────────────────────────────┘
              │ pop k1, take ONE task, workerRemain--        ▲
              ▼                                              │ doneCh (cap = MaxWorkers)
        go executeTask(k1, task) ─────────────────────────────┘
              (k1's token is held here; k1 is not in readyKeys)
```

令牌的三次流转：
- **首次派发**：`activeKeys` 里没有该 key → 建链表并把 key 推入 `readyKeys`（发放令牌）。
- **后续派发**：key 已存在 → 只追加任务，**不推 `readyKeys`**（不发第二个令牌）。这一步就是串行性的全部实现。
- **任务完成**：`doneCh` 通知调度器归还令牌 —— 链表非空则重新推入 `readyKeys` 队尾，为空则从 `activeKeys` 删除，key 的痕迹随之消失。

因为令牌唯一，同一个 key 绝不可能有两个任务同时在跑；因为归还时推的是**队尾**且每次只取
**一个**任务，调度天然是 key 之间的轮转，热点 key 不会把其他 key 饿死。

## 3. `MaxWorkers` 是并发额度，不是 goroutine 池

本包不复用执行 goroutine：每个任务 `go executeTask(...)` 一次性起、跑完就结束。
`MaxWorkers` 的真身是 `workerRemain` 这个计数器 —— 一个信号量，而非池大小。

这个选择让调度器彻底摆脱了 worker 生命周期管理——不需要协调自动缩容时的 worker
注销与新任务唤醒。代价是每个任务多一次 goroutine 创建。

`doneCh` 的容量恰好取 `MaxWorkers`，这不是随手写的数：在途任务数受 `workerRemain` 限制，
不可能超过 `MaxWorkers`，所以完成通知**永远不会阻塞**发送方。若容量取小，
执行 goroutine 会卡在 `doneCh <-` 上；而调度器此刻可能正阻塞在别处 —— 死锁。

## 4. 关闭：drain 而不是丢弃

`Close` 只取消 ctx，调度器随即从主循环转入 `drain`：继续收任务、继续调度，
直到 `workerRemain` 回满且 `activeKeys` 为空才退出。已经进入调度器的任务都会跑完，
不会因为关闭而被丢掉。`WaitClose` 在此基础上再等所有执行 goroutine 落地。

`drain` 的每一轮都**先非阻塞地把 `taskCh` 缓冲区收干净，再判定退出**。这一步不是优化，
而是正确性所必需：`run` 的 select 在 `ctx.Done()` 与 `taskCh` 同时就绪时是随机选的，
若先命中 `ctx.Done()` 就会带着满缓冲进入 `drain`；少了这一步，drain 会立刻认定"无事可做"
而退出，把那些**在 `Close` 之前就已经成功入队**的任务丢掉——调用方拿到的却是 `nil`。

## 5. 已知限制

**与 `Close` 并发的 `Dispatch` 可能静默丢任务。** `Dispatch` 先读 `closed` 标志（此时为 false），
随后 `Close` 执行、drain 收干缓冲区并判定"已无事可做"而退出；这时 `Dispatch` 才把任务塞进
`taskCh` 的缓冲区，再无人接收。调用方拿到的是 `nil`，`WaitClose` 也返回 `nil`，任务却从未执行。
要求零丢失时，必须由调用方保证所有 `Dispatch` 都在 `Close` 之前**返回**——只有真正与 `Close`
交错的那一次会中招，先于 `Close` 返回的 `Dispatch` 由 §4 的缓冲区收尾保证不丢。

**单个 key 的积压没有上限。** `WithQueueSize` 限制的是入口 channel，任务被调度器收下后
就转入 per-key 链表，链表不设上限。写入速度长期超过执行速度的热点 key 会持续吃内存，
`ErrQueueFull` 不会提前告警。需要限流请在调用侧做。

**`WithQueueSize(0)` 是陷阱。** 入口是非阻塞发送，无缓冲 channel 意味着只有调度器恰好
停在接收点时才能成功，`Dispatch` 几乎必然返回 `ErrQueueFull`。

**`activeKeys` 的内存按峰值驻留。** key 用完即弃时它的条目会被 `delete` 掉，但 Go 的 map
不会归还底层桶数组：调度器的常驻内存看齐的是**历史峰值活跃 key 数**，而不是当前值。
key 空间大且潮汐明显时（例如每天一批全新 uid），这块内存不会自己降下来。

**调度器是单点。** 所有派发都要经过一个 channel 和一个 goroutine，整体派发吞吐的上限
就是这个 goroutine 的处理能力，与 `MaxWorkers` 无关。

## 6. 性能特征

派发路径是一次非阻塞 channel 发送加一次原子自增；真正的开销在调度器侧 ——
每个任务对应一个 map 查找、两次链表操作和一次 goroutine 创建，稳态下每次派发若干次小分配，
量级明显高于普通 gopool。它换来的是按 key 的串行语义，因此**只在确实需要该语义时才用**。

派发吞吐对 key 的分布不敏感：单 key 与多 key 的差异只体现在能否用满 `MaxWorkers`，
调度器的每任务开销是一样的。
