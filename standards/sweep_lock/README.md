# sweep_lock 设计

`sweep_lock` 是 `provider.DistributedLockI` 的装饰器：把因基础设施错误而失败的
`Release` 记下来，在后台重试直到锁被真正释放。它是 drop-in 的，可以直接替代原锁
传给 `dispatcher.WithStateful`。

本文说明**为什么这么设计**。各 API 的具体语义、参数与调用约束见代码注释（`go doc`）。

---

## 1. 它解决的问题

锁记录的语义是"节点 X 正在跑对象 K"。如果 `Destroy` 阶段的 `Release` 抛出基础设施错误，
而进程本身继续活着，这条记录就留在那里指向一个**谁都没在跑**的对象。

对端无法把它和一条活着的 claim 区分开：X 还在哈希环上，holder 里的 timestamp 也不老，
`checkHostDown` 不成立，于是接管条件永远不满足。结果是这个对象在整个集群里
**直到锁 TTL 到期**（dispatcher 默认 24 小时）才能重新创建——一次瞬时的 Redis 抖动
被放大成一个数小时的可用性事故。

注意崩溃场景并不需要这个装饰器：进程没了，节点会从环上消失，对端走 `checkHostDown`
正常接管。真正没有兜底的恰恰是"进程活着但 Release 失败"这一种。

---

## 2. 安全性论证：I1 与 I2

后台重试意味着一次 `Release` 可能在任意晚的时刻才发出。危险在于：那时这个 key 可能
已经属于别人，删掉它就等于亲手制造双实例。这一节论证为什么这不会发生，以及论证在哪里
停止生效。

### 2.1 第一层防御：底层 Release 本身就是 CAS

`Release` 只在存储值仍等于这条 claim 的 holder 时才删除（见
[lock/README.md](../lock/README.md) §2）。所以重试不可能删掉另一个节点的锁，也不可能
删掉本节点**重启之后**的锁——holder 里编码了进程的 `createTimestamp`，重启会换一个值。

剩下唯一危险的情形是：**同一个进程用同一个 holder 值重新拿到了这个 key**。而这恰恰是
dispatcher 的既定设计（holder 在进程存活期内恒定，见
[dispatcher/README.md](../../dispatcher/README.md) §2），所以它一定会发生。

### 2.2 两条不变量

```
I1   all writes to one key (Acquire / Release / Refresh) are serialized in-process
I2   a successful Acquire discharges that key's pending claim
```

I1 由 `internal/keylock` 提供：一把引用计数的 keyed mutex，同 key 互斥，不同 key 从不
争用，空闲时不留内存。I2 由 `Acquire` 成功路径上的 `dischargeAny` 提供。

### 2.3 为什么这两条就够了

考虑一条已登记的 claim `(K, H)` 和一次新的 `Acquire(K, ..., H)`：

- 由 **I1**，后台的 `sweepOne(K)` 和 `Acquire(K)` 不可能交错，只有先后两种顺序。
- **sweep 在前**：它释放的是旧的、确实该释放的那把锁；随后的 `Acquire` 从干净状态
  重新拿锁。正确。
- **Acquire 在前**：由 **I2**，claim 已被解除；`sweepOne` 进入临界区后重新读该 key 的
  claim，读到空，直接返回，不发出任何 `Release`。正确。

穷举到此为止——因为 I1 排除了第三种可能（交错）。

**`sweepOne` 必须在临界区内重新读 claim**，不能用批次快照里的那一份。快照是在临界区外
取的：取到的那一刻 claim 还在，但等它拿到 key 锁时 `Acquire` 可能已经跑完并解除了它。
判断和动作必须落在同一个临界区里，否则 I2 形同虚设。

同理，两种解除是有意区分的：`Release` 成功后只解除**自己这条** claim（按 holder 匹配），
`Acquire` 成功后解除**任何**一条 claim。前者是"我把这件事做完了"，后者是"这个 key 现在
归我，之前欠的都不作数了"。一次针对别的 holder 的 `Release` 什么也证明不了。
`Release` 返回 `pass=false, err=nil` 也算解除：后端明确告诉你这把锁不是你的，你就不欠
任何释放义务了。

`Refresh` 不改 pending，但同样放进 key 锁里——I1 说的是"所有写操作"，让不变量保持
无例外比省一次加锁重要。`GetHolder` 是读，不参与串行化。

### 2.4 边界：排的是调用顺序，不是命令落到后端的时刻

I1 和 I2 都只作用在**进程内**：它们保证的是这几个函数调用之间的先后，而**不是**这些
调用所发出的命令最终在后端执行的先后。

一次 `Release` 在客户端超时返回错误之后，对应的命令仍可能在网络里或服务端队列里，
并在之后某个时刻才生效——那时本进程可能已经重新 `Acquire` 了同一个 key。底层 CAS 仍然
限制了破坏面（只有 holder 恰好相同才会删除），但这正是 §2.1 说的"同进程同 holder"缺口，
而它发生在进程之外，keylock 管不到。

所以这个装饰器的定位是明确的：**把"Release 失败"从一个持续数小时的可用性事故，降级成
一个秒级的、可观测的滞后**；它不是一个在任意后端行为下都成立的正确性证明。真正的兜底
仍然是锁 TTL、对端接管，以及后端客户端必须自带有界超时。相关契约见根
[README.md](../../README.md) §4.1。

---

## 3. 一个 key 最多一条 claim

前提：调用方只释放自己 `Acquire` 过的 holder，且不会去释放一个已被更新的 `Acquire`
取代的 holder。在 Hive 里这条自然成立——`ObjectManager` 对同一 key 始终使用同一个
holder 值。

前提被破坏时（同一 key 上出现第二个不同的 holder），代码**保留旧的**并打 Error 日志。
覆盖是更糟的选择：被覆盖掉的那条义务再没有第二个地方会重试它，而这行 Error 日志是这类
契约破坏唯一能被发现的入口。

---

## 4. 退避与批量

- sweep 成功 → interval 回到 `defaultInterval=5s`；失败 → interval 翻倍，上限
  `defaultMaxInterval=60s`。
- sweep 在**第一个**失败的 key 上就返回 false 中止整批：后端不可达时，把剩下的 key 挨个
  再试一遍只是在放大压力。
- 构造时钳制 `maxInterval = max(maxInterval, interval)`。倒置的参数（interval 60s、
  maxInterval 5s）会让"失败"这个信号把重试间隔从 60s 缩到 5s——**后端故障反而换来更紧的
  重试循环**。钳制之后退避只可能变慢，不可能变快。
- `defaultBatch=256` 限制单轮尝试的 key 数：一次大规模 Destroy 撞上后端故障会瞬间积压出
  大量 claim，不设上限的话后端一恢复就会被一整轮打穿。

---

## 5. Close 与 Flush 的取舍

**Close** 取消 sweeper 并最多等 `closeTimeout=5s`。`DistributedLockI` 不接受 context，
一次卡在后端调用上、或卡在等待 key 锁上的 sweep **无法被取消**；这里选择放弃等待，
而不是挂住调用方——停机流程被一个已经故障的后端无限期拖住是更坏的结果。

代价必须说清楚：`Close` 可能在 sweeper 仍在运行时返回，一次在途的 `Release` 也可能在
`Close` 返回之后才落地。此外 Lock 本身在 `Close` 之后仍然可用（四个方法照常转发），
只是没有后台重试了：此后失败的 `Release` 仍会登记 claim，但不会有人去清。剩余的 claim
交给锁 TTL 和节点离环后的对端接管。

**Flush** 的定位是"`Dispatcher.Close` 已经返回、所有 `Destroy` 都试过一遍"之后的收尾：
把 pending 推到 0，或推到 ctx 结束，并返回还剩多少。ctx 的检查粒度是**两次 sweep 步骤
之间**——它打断不了一次在途的后端调用，也打断不了对一把被并发 `Acquire` 持有的 key 锁的
等待。这同样源于 `DistributedLockI` 没有 context：想让这些等待有界，只能靠后端客户端
自带的超时配置。

---

## 6. 观测

`hive_sweeplock_pending` 是**进程级** Gauge（对进程内所有 Lock 求和），持续大于 0 就意味着
有对象被锁在"无法创建"的状态里，应当告警。`hive_sweeplock_pending_seconds` 记录 claim
从登记到解除的时长，用来判断后台重试是否真的在推进。指标清单见根
[README.md](../../README.md) §6.2。
