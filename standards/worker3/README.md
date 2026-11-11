# worker3：WorkerManager 的标准实现

`worker3` 实现 `provider.WorkerManagerI`：为每个对象提供串行执行，并管理对象的创建、关闭、迁移、淘汰与停机。
本文说明它**为什么这样设计**——执行模型、状态机、各条顺序规则背后的竞态、以及明确不保证的事情。
配置项、方法语义与用法见包注释（`go doc ./standards/worker3`）；指标见根 [README.md](../../README.md) §6。

---

## 1. 设计目标

| 目标 | 含义 |
|------|------|
| 串行 | 同一对象除 bypass 外的所有回调互不重叠；Kill 的接手是唯一的、显式的例外 |
| 不丢 | 入队成功的任务恰好被调用一次（执行，或以错误完成）；关闭与 kill 请求不会丢失 |
| 不重叠 | 同一 key 的新实例只能在旧实例 `Destroy` 返回（分布式锁已释放）之后在本节点创建 |
| 有界 | halting 有截止点；`Destroy` 并发有硬上限且不被长尾拖住；停机按进度等待并有停滞上限 |
| 简单 | 每个字段只需要回答「谁拥有它」；同步原语尽量少 |

这些目标针对的是同一组结构性问题：决策分散在多个并发执行者里、控制消息会丢、队列没有「封口」、Kill 没有执行权交接、
批量关闭等待的不是真正的完成。worker3 不是逐个修补它们，而是换了一个让这些问题无处产生的结构。

---

## 2. 执行模型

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

- **每个对象一个 worker goroutine，只负责执行。** Init、业务任务、`IterateShard` 任务（续锁）、Tick、BeginDestroy、Destroy 全部在它上面串行发生。
- **一个 manager 事件循环，只负责决策。** 迁移、停机、tick 分片、淘汰、卡死探测、失败表清扫都在这一个 goroutine 里串行处理，每个事件处理到底，
  彼此之间不需要任何同步。处理器只对每个 worker 持 mailbox 锁片刻、读写几个字段，从不执行用户代码。
- **通信是单向的。** 调用方与 manager 只在 worker 的 mailbox 里入队或置标志。**worker 从不向 manager 发送消息，manager 也从不等待 worker。**
  因此不存在「消息来自哪一代 worker」「消息丢失」「发送后 worker 卡死、manager 一直记账」这几类边界，manager 也不必活到所有 worker 结束。

### 2.1 状态归属

| 状态 | 拥有者 | 同步方式 |
|------|--------|----------|
| worker 私有：managed object、关闭原因、halting ctx | worker goroutine（Kill 接手后归接手者） | 无需同步；交接经 mailbox 锁建立 happens-before（§8） |
| mailbox：队列、业务条目数、入口级别、标志、`exec`、`state`、停泊标记、淘汰与探测用的记录 | 共享 | mailbox 锁 |
| 访问位 | 共享 | 原子量（bypass 调用方不取 mailbox 锁） |
| bypass 准入 | 共享 | `ScopedWaitGroup` |
| worker 表 | 共享 | `ConcurrentHashMap` 的桶锁 |
| 停机屏障、存活计数 | 共享 | 原子量 |
| 失败表 | 共享 | 一把互斥锁（只在冷路径上取；表为空时所有路径都不取） |
| Destroy 名额 | 共享 | 信号量 channel |

### 2.2 锁顺序

只有两条边，都从桶锁出发：**桶锁 → mailbox 锁**、**桶锁 → 失败表的锁**。mailbox 锁与失败表的锁都是叶子：持有它们时不取任何别的锁、不访问 map、
不调用回调——唯一的例外是 `ManagedObjectI.CloseRequested()`，按契约它是一次原子读。需要先看 mailbox 再改失败表的地方，都在 mailbox 锁内做出决定、出锁后再取表锁。
用户代码永远不在任何锁内执行。

---

## 3. mailbox

mailbox 是 worker 与外界的唯一接口。临界区内只做 O(1) 的队列与字段操作。

```
 mailbox (mu)
   queue  : fifo of entries {task, kind = business | maintenance}    <- the only queue
            biz    = number of business entries (QueueSize applies to biz only)
   intake : open -> closing (halting) -> sealed(err)                 <- who may still enqueue
   flags  : kill | close(reason) | tick(latest round)                <- coalescing, never full
   exec   : idle | stealable | pinned | stolen ;  execSeq           <- what the goroutine is doing
   state  : init | running | halting | sealing | bypass-wait | await-permit | destroying | done
   parked : the goroutine is blocked waiting for notify
```

### 3.1 一条队列，三个标志

业务任务（`Dispatch` / `TryDispatch`）与维护任务（`IterateShard`，目前只有续锁）在**同一个 FIFO** 里。队列是变长的：首次入队才分配，
排空时归还大数组，所以空闲对象几乎不占内存。`QueueSize` **只限制业务任务**；维护任务不计入、不因满被拒——续锁不能因为业务积压而丢失，
而它的数量由调用频率决定，本来就很少。

控制面全部是**可合并的标志**：kill、close（先到的原因生效）、tick（只保留最新轮次）。标志不占容量、不会满、不会丢，置位方不需要任何
「是否已送达」的记账与重试。这是与「控制消息排队」的根本区别：一个容量有限的控制队列，要么在满时丢消息，要么让发送方阻塞，两者都会把复杂度推给上层。

tick 是标志意味着：允许遗漏中间轮次，只执行最新的一次；tick 不因业务队列满被丢弃（它往往承担定期存盘，恰恰是过载时最不该丢的）；
代价是 tick 与业务任务之间不保持 FIFO 顺序。

置位方在 mailbox 锁内按 `state` 过滤：tick 只在 running 登记；close 只在 init / running 登记（init 中登记的在 Init 成功后生效）；
kill 在 destroying 之前都登记。所以已经进入关闭的 worker 不会被无关的事件唤醒。

### 3.2 入口分两级关闭

三个入队入口对应两类调用方。`Dispatch` 承载 RPC、cast、新建 stream 连接——它们都能在客户端重试；`TryDispatch` 承载已建立 stream 的消息与
Disconnect——它们没有重试，正是 halting 窗口要保护的对象。

| 入口级别 | 对应阶段 | `Dispatch` | `TryDispatch` | `IterateShard` 的 dispatch |
|----------|----------|------------|---------------|----------------------------|
| open | init、running | 入队 | 入队 | 入队 |
| closing | halting | `ErrHalting`，不入队 | 入队 | 入队 |
| sealed | sealing 及之后；Init 失败；被 Kill | 封口时登记的错误 | `ErrObjectNotExist` | `ErrObjectNotExist` |

halting 一开始就拒绝 `Dispatch`，而不是让它入队后再以 `ErrHalting` 完成：那些注定失败的 RPC 会与 stream 尾部消息争用同一个 `QueueSize`，
RPC 流量大的对象在 halting 中队列被填满，尾部消息反而被丢弃——正好破坏 halting 要保证的东西。在入口拒绝更快，也不占容量。

`TryDispatch` 把「已封口」视为「不存在」：stream 的 Disconnect 只把 `ErrObjectNotExist` 当作正常终态。

### 3.3 封口与「恰好一次」

封口在 mailbox 锁内完成，之后的入队立即返回封口时登记的错误，任务不会被调用。

入队成功的条目在任一时刻恰好处于以下之一：在队列中；已被唯一的执行者取出、正在或即将被调用；已被调用。由此：

1. 正常路径每次在锁内只取一项，取出的那一项由取出者立即调用；
2. 每一条退出路径（Init 失败、kill、正常收尾）都先在锁内封口，再把剩余条目一次取到局部列表，交给**唯一的**一个执行者逐个以错误完成；
3. 封口后不可能再有入队成功；
4. 被 Kill 接手时，worker 手里只有那一项正在执行的条目，其余仍在队列中，由接手者封口后取走。

所以入队返回 nil 的条目恰好被调用一次，返回错误的条目从不被调用。这条论证不依赖 map 的删除顺序：worker 总是**先封口、后从 map 摘除**，
所以 `Dispatch` 可以用桶读锁找到 worker、在桶锁之外入队——拿到旧指针的入队只会得到封口错误。

**生命周期的收尾不等「以错误完成」。** 以错误调用任务仍然是在执行用户提供的闭包，它可能阻塞。所以 Init 失败的 worker 先摘除自己、后完成排队条目；
kill 路径把取出的列表交给一个单独的 goroutine，自己立即继续 Destroy。一个在错误分支里阻塞的回调只会拖住同一份列表里排在它后面的错误完成，
拖不住摘除、Destroy，也拖不住 Kill 的返回。

### 3.4 唤醒

worker 在阻塞等待之前，在同一个临界区里先检查「是否已有事可做」，没有才置停泊标记再出锁等待。生产者在同一把锁内看到停泊标记才清掉它，
并在出锁后非阻塞地向容量为 1 的 `notify` 发一次信号；worker 忙时生产者不触碰 channel。

**`notify` 只表示「回来重新检查」，从不代表任何具体事件。** 它可能是陈旧的：生产者清掉停泊标记后、发送之前，worker 可能已经被别的 channel
（halting 的完成信号、期限、Destroy 名额）唤醒并离开。所以每次等待返回后，worker 都回到锁内复查真实的标志与队列。
把一次陈旧唤醒当成 kill，会让普通关闭以 ForceKill 绕过 Destroy 名额。

### 3.5 取下一项的顺序

```
kill  >  close  >  tick  >  queue entry (business | maintenance)
```

外加一条交替规则：**刚执行完一次 tick、且队列非空时，下一项先取一个队列条目。** 否则当 Tick 的执行时间超过 tick 周期时，每次回调返回时下一轮 tick
都已置位，队列（包括续锁）会被永久饿死，而没有任何回调卡住。

每个任务只加一次 mailbox 锁：回调返回后，在同一个临界区里依次检查是否已被接手、查询关闭请求、取下一项。业务队列已满时，`Dispatch` 先读一个原子提示值、
不抢锁直接失败；入口离开 open 时提示值被置为一个专用值，使关闭后的请求进入锁内读取终态，而不是拿到 `ErrObjectBusy`。

---

## 4. 投递契约

| 入口 | init / running | 业务任务已满 | halting | 已封口 | 被 Kill | Init 失败（摘除前） | 退避期内 | key 不存在 |
|------|----------------|--------------|---------|--------|---------|---------------------|----------|------------|
| `Dispatch` | 入队 | `ErrObjectBusy` | `ErrHalting` | `ErrHalting` | `ErrObjectMoved` | Init 的错误 | 记录的 Init 错误 | 新建 worker 后入队 |
| `TryDispatch` | 入队 | `ErrObjectBusy` | 入队 | `ErrObjectNotExist` | `ErrObjectNotExist` | `ErrObjectNotExist` | `ErrObjectNotExist` | `ErrObjectNotExist` |
| `IterateShard` 的 dispatch | 入队 | 入队 | 入队 | `ErrObjectNotExist` | `ErrObjectNotExist` | `ErrObjectNotExist` | — | — |
| `TryExecute` | running 时立即在调用方执行，否则 `ErrObjectNotExist` | — | `ErrObjectNotExist` | `ErrObjectNotExist` | `ErrObjectNotExist` | `ErrObjectNotExist` | `ErrObjectNotExist` | `ErrObjectNotExist` |

- `Stop` 开始后 `Dispatch` 一律返回 `ErrClosing`；`TryDispatch` 不受影响，halting 中的 stream 尾部消息仍能入队。
- `TryExecute` 返回 `ErrObjectNotExist` 时 middleware 回落到 `Dispatch`，所以 halting 中的 bypass 请求最终得到 `ErrHalting`。
- 以 `err != nil` 调用任务时，传入的对象可能为 nil，任务必须先检查 err 并立即返回。

---

## 5. 生命周期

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
     the Kill caller does the same on its own goroutine; the worker exits silently when it wakes (section 8)
```

### 5.1 init

工厂与 `Init` 的 panic 被 recover，按 `core.ErrServerPanic` 失败处理。成功后，在 mailbox 锁内记下对象并进入 running，同时读出此刻有没有 kill / close；
出锁后，没有标志才开放 bypass——对象引用先写、bypass 后开，建立 bypass 读它的 happens-before。Init 期间登记的关闭在第一次取下一项时就会被看到，
先于任何队列条目。

### 5.2 关闭流水线

**halting。** 入口降为 closing，关闭 bypass 准入，以 `BeginDestroyTimeout` 为期限调用 `BeginDestroy`。按契约它**立即返回**：HALTING 的发送与对接收结束的等待都在后台进行，
返回的 channel 在全部 stream 接收结束或期限到达时关闭。之后逐项执行已在队列中的条目与陆续到达的 stream 尾部消息；**每一项之前**都检查完成信号与期限——
「只要有任务就先跑任务」会让一个持续有流量的对象永远走不出 halting。

**sealing。** 以 `ErrHalting` 封口，然后执行已接收的条目（有限个）。halting 之前入队的 RPC 由 dispatcher 的包装得到 `ErrHalting`，stream 尾部消息照常处理。
正常的 EOF 路径下，stream 的最后一条消息在接收结束信号之前入队，所以「完成 → 封口 → 排空」不丢尾部消息；期限到达后的封口会让之后到达的消息被丢弃。

**bypass-wait。** 等 halting 开始前已准入的 bypass 全部返回。它在封口**之后**：若在队列仍开放时等待，bypass 内同步调用同一对象会形成「worker 等 bypass、bypass 等 worker」的环；
封口之后它立即得到错误。等待本身不监听 `notify`，所以进出这一步各有一次交接：

```
 lock; if kill { unlock; kill path }                    // a kill registered while exec was idle must not be slept through
       state = bypass-wait; exec = stealable; execSeq++
 unlock
 bypass.Wait()                                          // a Kill arriving from now on steals
 lock; if exec == stolen { unlock; return }             // checked before anything else
       exec = idle
 unlock                                                 // then await-permit, which checks kill again
```

检查 kill 与发布 `stealable` 在同一个临界区里：Kill 要么在此之前登记了标志（被这次检查看到），要么在此之后到达（看到 `stealable`，接手）。

**await-permit → destroying。** 见 §7。`Destroy` 返回的 error 与 panic **只记日志**，不改变后续流程：存盘失败的重试与兜底由业务在 `Destroy` 内部处理。

**done。** 按身份从 map 摘除（不会删掉同 key 的另一个 worker），存活计数减一，goroutine 退出。摘除发生在 `Destroy` **返回之后**：
锁释放前同 key 的请求只会进入已封口的旧 worker 并得到可重试的 `ErrHalting`，不会在本节点创建出与旧实例重叠的新实例。

### 5.3 主动关闭

业务在 RPC、cast、bypass 或 Tick 中用 `core.CloseObject` 请求关闭；识别与结果还原在 middleware / dispatcher，worker3 **不解析错误**，只在每个回调之后查询
`ManagedObjectI.CloseRequested()`。因此关闭在下一次业务执行之前生效，是确定性的，不依赖 manager 往返。回调期间若同时到达了外部的 close 标志，外部原因优先。

bypass 在调用方 goroutine 上执行，worker 看不到它的返回：`TryExecute` 在 bypass 返回后、仍在 bypass 计数之内查询关闭请求，若已请求就给**准入这次 bypass 的那个 worker**
置 close 标志。请求绑定对象实例，不会误关同 key 的下一代实例。

---

## 6. Init 失败与退避

Init 失败时，在 mailbox 锁内一次完成封口（登记 Init 的错误）、取走排队条目；出锁后先摘除自己，再以 Init 的错误完成取走的条目。
封口之后、摘除之前到达的 `Dispatch` 拿到的是同一个 Init 错误，而不是一个会被客户端快速重试放大的可重试错误。

退避是否发生、持续多久由业务决定：配置一个策略函数，入参是 key、**连续失败次数**与 Init 的错误，返回退避时长。worker3 只负责记数与执行。
路由类错误（`ErrWrongNode` / `ErrWrongFlag` / `ErrRetry`）从不咨询策略：它们表示归属还没落定，客户端的快速重试正是等待归属的方式。

### 6.1 失败表

失败记录放在一张独立的小表里，不占 worker 表、不占 goroutine，也不是 worker 生命周期中的一个状态：

```
 failures (one mutex; an atomic length makes "table is empty" lock-free)
   key -> { failures, until, err, routeKey }           forgetAt = until + InitFailureWindow

 admit(key)   -- the create callback of GetOrSetAndDo: bucket write lock held, key absent from the worker map
   closed                              -> ErrClosing, create nothing
   namespace contains ':'              -> InvalidArgument, create nothing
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
   common tail of EVERY failed Init, including the routing-error exit:
       seal(err), noting in that critical section whether a close / kill flag is registered;
       after unlocking, if one is: failures.delete(key);
       remove(self), live--; then fail queued (never before the removal); exit

 Init succeeded
   table not empty -> failures.delete(key)
```

**退避期内不会出现新的 Init**，只靠两条顺序规则：失败的 worker **先写记录、后从 map 摘除**；准入**在桶写锁内**查表，且只在 key 不在 map 中时发生。
同 key 的下一个 worker 只能在前一个被摘除之后准入，那时记录已经写入。

其余几条规则各自对应一个竞态：

- **准入的时刻就是它取到表锁的时刻**：时钟在表锁内采样，与读记录在同一个临界区。若在表锁之外采样，清扫可以插在采样与读表之间，让一次窗口内的准入丢掉计数。
- **Init 期间收到过关闭请求的 worker 不留下记录**，而且这一步在所有 Init 失败共用的收尾里。顺序是「先写、封口时再撤销」而不是「先看标志再决定写不写」：
  迁移处理先给 worker 置 close、后删除表中不属于本节点的记录，于是要么 worker 封口时看到了标志并自己撤销，要么它封口在前、记录写得更早，随后的表清理一定看得到。
  否则一个跨过环更新的 Init 会留下一条不属于本节点的记录，让之后误投到本节点的请求拿到陈旧的 Init 错误而不是 `ErrWrongNode`。
- **只在「worker 不存在、准备新建」时查表**：`Dispatch` 命中已有 worker 的路径从不访问失败表，热路径的开销与没有退避功能时完全相同。
- `Kick` / `Kill` 在表非空时**总是**结束该 key 的本次退避（保留连续次数，也不会延长已经结束的退避），不以「map 里有没有 worker」为条件：
  失败的 worker 在写完记录、封口之后到摘除之前还留在 map 里，那一刻的 Kick 只看到一个已经结束的 worker。

「连续」按重试的**准入**时刻定义：在遗忘时刻之前被准入的下一次 Init 延续这一轮，无论它何时失败。计数在 Init 成功、超过保留窗口无重试、记录被迁移删除、
Init 期间登记了关闭这几种情况下归零。

### 6.2 大小与回收

**表不设上限。** 记录数等于「退避期加保留窗口内 Init 失败过的不同 key 的数量」。能让它无限增长的只有随机 key，而随机 key 是攻击流量，应该在业务前侧被拒绝；
一个框架内的上限在被打满之后牺牲的反而是正常 key 的退避。

逻辑遗忘由准入按遗忘时刻判定，与物理回收无关。物理回收由 manager 周期性清扫；清扫之后若表已缩到高水位的一半以下，就把剩余记录拷贝到一张新表——
Go 的 map 删除元素后不归还桶。任何一方删掉最后一条记录时直接丢弃旧表，因为清扫只在表非空时运行。清扫与重建不影响任何正确性结论。

失败表里的 key 不是对象：不计入 `Count()`，`Exist()` 返回 false，tick、淘汰、探测、`IterateShard` 都看不到它；退避中的 key 不持有分布式锁。

---

## 7. Destroy 并发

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

- **只限 Destroy 阶段。** halting、sealing、bypass-wait 都不占名额，worker 在真正要调用 `Destroy` 时才申请。能 Destroy 的时刻只有 worker 自己知道；
  若在发起关闭时就分配，名额会在整个排空期间被占着，一个长尾对象拖住一整批。
- **不经过 manager。** 由 manager 发放名额需要 worker → manager 的反向消息，随之而来的是「被 kill 的申请者占着名额」「manager 必须活到所有 worker 结束」这类边界。
  信号量让申请与归还都发生在 worker 自己的 goroutine 上。
- **kill 与令牌同时就绪**时 `select` 可能选中令牌，所以拿到令牌后在锁内复查 kill：「是否走普通 Destroy」与「之后的 Kill 是否生效」由这一个临界区决定。
- **名额不设租约超时。** 超时归还会让真实并发随时间无上限增长。卡住的 `Destroy` 永久占一个名额——这是业务缺陷，由卡死探测报告。
- **Kill 豁免名额。** `DestroyConcurrency` 限制的是普通 Destroy 的并发；Kill 是紧急路径，不触碰信号量。
- 顺序是尽力而为：只承诺不饿死，不承诺严格 FIFO。

批量关闭（迁移、停机）的排空速率是 `DestroyConcurrency / 单次 Destroy 耗时`。它既要低到不压垮存储，又要高到让迁移中的对象在客户端重试预算内完成交接（§11）。

---

## 8. Kill

前提：**被 Kill 的对象已经阻塞在业务逻辑中，且在 Kill 过程中不会醒来。** 目标是框架自身的状态没有数据竞争，卡住的 worker 醒来之后不再触碰任何状态，
而 worker 并没有卡住时 Kill 不与它争抢。**Kill 的完成不依赖任何任务行为。**

`exec` 记录 worker goroutine 此刻在做什么：

| `exec` | 含义 | Kill 的做法 |
|--------|------|-------------|
| `idle` | 在两项之间，或停泊等待 | 置 kill 标志并唤醒；worker 在下一次检查时以 ForceKill 销毁 |
| `stealable` | 正受业务代码支配：执行业务任务、维护任务、tick，或在等在途 bypass 返回 | 接手 |
| `pinned` | 正在执行不可接手的生命周期步骤：Init、BeginDestroy、Destroy | 置 kill 标志（Destroy 中则无事可做） |
| `stolen` | 执行权已被 Kill 取走 | 无事可做 |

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

- **接手 = worker 私有状态的所有权转移。** worker 在置 `stealable` 之前完成的所有写，经同一把锁对接手者可见。接手者执行的正是 worker 收到 kill 标志时会执行的
  同一段销毁逻辑，所以 worker 身上的义务被一并履行；设计上不存在第二份销毁逻辑。
- **交接边界是整个任务，不是业务回调。** 任务包装在业务回调前后还会修改框架状态（例如 stream 的登记与注销），这些写不经过这次交接。
  所以 `ManagedObjectI` 的契约要求：`Destroy` 可能在另一个 goroutine 上与一个卡住的任务并发调用，实现必须自行同步会被两者同时触及的状态。
- **不可接手的步骤**：Init 中途接手会泄漏分布式锁，Destroy 被接手会重复销毁，BeginDestroy 按契约立即返回、没有接手的必要。
  持有 Destroy 令牌的 worker 一定处于 `pinned`，所以接手者从不需要处理名额。
- **Kill 不等在途 bypass**：只关闭准入，随即 Destroy。bypass 路径只读对象引用（Init 之后不可变，Destroy 也不清空），所以框架自身的状态没有竞争。
- 被 Kill 的对象：排队条目以 `ErrObjectMoved` 完成，`Destroy` 返回后才从 map 摘除。

**不在保证之内**：业务状态。被接手的回调事后醒来、在途的 bypass，都可能与用户的 `Destroy(ForceKill)` 并发读写业务字段；被接手的那个在途请求不会得到结果，
调用方靠自己的超时结束等待。卡在 Init 或 Destroy 中的对象无法被 Kill 解救；Kill 自己执行的 `Destroy` 若卡住，Kill 调用也随之不返回。

---

## 9. bypass

bypass（`TryExecute`）在调用方 goroutine 上立即执行，与 worker 并发。准入复用 `ScopedWaitGroup`：Init 成功后开放，halting 开始时关闭，
正常关闭在 Destroy 之前等在途调用返回（Kill 不等）。

准入是 bypass **唯一**的检查：已准入的调用即使随后对象进入关闭也照常完成。bypass 路径不读取对象的 halting 状态——那个字段因此可以继续只属于 worker goroutine。

bypass **计为活跃**：准入成功后置访问位，返回时再置一次。持续被只读请求访问的对象不是空闲的。

---

## 10. manager 循环

```
 for {
   select {
   case req := <-inbox:       migrate -> scan every bucket, reply
                              stop    -> scan every bucket, reply, close(done), return
   case shard := <-tickC:     set the tick flag on the running workers of one shard
   case shard := <-probeC:    probe the workers of one shard
   case <-evictC:             eviction scan
   case <-sweepC:             sweep the failure table
   }
 }
```

每个事件处理到底再取下一个，扫描不分块：manager 手里没有任何怕被推迟几十毫秒的事件——tick 与探测的分片在 channel 里缓冲，`Kick` / `Kill` / 公开的 `Tick`
不经过 manager。

**扫描是「快照后处理」**：先在桶读锁内把该桶的 worker 指针拷贝出来，再在桶锁之外逐个处理（置标志、探测、调用调用方给的判断函数）。
桶锁因此只被持有一次拷贝的时间，调用方的回调也从不在桶锁内执行；manager 循环复用同一个快照缓冲，扫描不产生与对象数成正比的垃圾。
快照里的指针可能已经过时，这没有害处：对已经结束的 worker 置标志是空操作。准入屏障与迁移的论证也不受影响——它们依赖的是
「创建与插入同在桶写锁内」，所以每个桶在被拷贝的那一刻，之前完成的创建都在快照里，之后的创建都能读到更新后的状态。

### 10.1 迁移

`CheckAndKickObjects` 让 manager 扫描全部桶：给不属于本节点的 worker 置 `close(Migrating)`，删除失败表中不属于本节点的记录，然后回复。**不等待 Destroy 完成。**
「是否属于本节点」由调用方的判断函数回答，它拿到的是完整的 `ObjectKey`（失败表里的记录同样以完整的 key 询问）：框架按 RouteKey 判断归属，
同一个入口也可以按 namespace 或对象筛选。
正确性不依赖等待：创建与插入同在桶写锁内，读到旧环的对象一定在它的桶被扫描时已经在 map 中并收到标志；标志不会丢；新 owner 在旧实例释放锁之前得到 `ErrWrongFlag` 并重试。
它保证的是「最终关闭所有旧环对象」，不是「旧环对象不再执行任何业务」。dispatcher 的事件循环因此只同步等待一次扫描，不会被迁移阻塞。

### 10.2 停机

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

- **准入屏障**：`Stop` 先置 `closed`，manager 后扫描；准入在桶写锁内复查 `closed`，存活计数加一与发布在同一个临界区。同一个桶上，要么创建先于扫描（扫描一定看到它），
  要么扫描先于创建（创建一定读到 `closed`）。
- **`allDone` 以停机扫描完成为屏障**：「`closed` 置位后存活计数只减不增」不成立——准入可能已经在桶写锁内读到 `closed == false`、尚未加一。
  停机扫描完成之后才成立，所以只有 `done` 已关闭时才允许关闭 `allDone`，两边用同一个 `sync.Once`。
- **manager 在停机扫描完成后立即退出**：worker 的收尾不需要它。退出前清空并关闭失败表——准入已经关闭，表不会再被读取，跨过停机的 Init 失败也不再写入。
- **按进度等待**：只要还有对象在退出就继续等，连续一段时间没有进展才放弃；放弃时列出剩余对象与它们各自卡在哪一步。放弃之后，剩余对象在后台走完自己的生命周期。

### 10.3 淘汰

每个 worker 有一个访问位（原子量）：worker 取出与完成业务条目时、bypass 准入与返回时置位，置位都是「先读、为假才写」；维护任务与 tick 不置位，
所以周期性的续锁与 tick 不会让一个没有业务请求的对象保活。每一轮扫描：访问位为真就清掉它并记下「最近一次被看到活跃」的时刻；
空闲超过阈值的、以及总数超限时最久未活跃的若干个成为候选；对选中的 worker 在锁内**复查**（仍在 running、不在执行回调、没有排队的业务任务、没有标志、访问位仍为假），
成立就直接置 `close(IdleKick)`。

空闲时长的分辨率是一个扫描周期，换来的是热路径不读时钟、不取额外的锁。数量上限是异步的软目标。置位之后才到达的请求与「对象刚决定关闭、请求随后到达」是同一个固有的竞争，
请求得到可重试的 `ErrHalting`。

### 10.4 卡死探测

标志不占容量，所以「控制面满」不再是故障信号；真正的故障是 worker 长时间不回到循环。manager 周期性地在每个 worker 的锁内读取它的执行序号：
同一个步骤在两次观察之间持续达到 `StuckThreshold`，就计数并打 Warn。判定依据是**实际经过的时间**，观察时刻在该 worker 的锁内采样——只会晚报，不会早报。

**只告警，不处理。** 判断「是不是真的卡死、要不要 Kill」是人的工作。所以日志要说清卡在哪一类接口上：生命周期步骤与 tick 由 worker 自己知道；
哪个 RPC、哪种 stream 回调、是不是续锁，由构造任务的 middleware 与 dispatcher 在任务开始时登记到对象上的**活动标签**给出（`ManagedObjectI.Activity()`，出锁后读取）。
探测覆盖不到停机扫描之后的收尾（由 `WaitStop` 放弃时的清单覆盖）与 Kill 接手之后的收尾（Kill 调用本身不返回就是信号）。

### 10.5 续锁

续锁的调度留在 dispatcher（周期由锁 TTL 推导），经 `IterateShard` 投进各 worker 的普通队列，与业务任务串行执行；worker manager 不感知锁的 TTL。
它不因队列满被拒，不计为活跃。封口之后不再续锁，见 §11。

---

## 11. 不变量

| # | 不变量 |
|---|--------|
| 1 | 同一对象除 bypass 外的回调互不重叠。例外只出自 Kill：接手者的 `Destroy` 与被接手的回调；以错误完成排队条目的 goroutine 与 `Destroy` |
| 2 | 入队返回 nil 的条目恰好被调用一次；返回错误的从不被调用；维护任务从不因 `QueueSize` 被拒 |
| 3 | close / kill 标志不丢，且总是先于队列条目被处理 |
| 4 | `Destroy` 只对 Init 成功的对象调用，且恰好一次（worker 与接手者之间也恰好一次） |
| 5 | worker 只在 `Destroy` 返回后（或 Init 失败时）被摘除；摘除按身份 |
| 6 | 同一 key 在本节点任意时刻至多一个 worker、至多一个 Init 在执行、至多一个对象处于 Init 成功到 `Destroy` 返回之间 |
| 7 | 同时处于普通 `Destroy` 中的对象数不超过 `DestroyConcurrency`；等名额的对象不饿死；没有 kill 时绝不走 ForceKill |
| 8 | 从进入 halting 到封口的时间不超过 `BeginDestroyTimeout` 加当前回调的执行时间 |
| 9 | stream 接收结束之前入队的消息都在 `Destroy` 之前执行；halting 中 `Dispatch` 不占用尾部消息的队列容量 |
| 10 | 正常路径调用 `Destroy` 时没有在途的 bypass |
| 11 | `Stop` 开始后不再创建新 worker；之前创建的都会收到关闭；`WaitStop` 不会误判「全部完成」而提前返回 |
| 12 | 退避期内不调用 Init；连续失败次数只在约定的情况下归零，与物理清扫的时机无关 |
| 13 | 被 Kill 接手后，worker 醒来不再读写任何 worker / manager 状态 |
| 14 | 同一 worker 至多一个未执行的 tick，执行时拿到最新轮次；两次 tick 之间队列非空时至少执行一个队列条目 |
| 15 | worker 从不向 manager 发送消息，manager 从不等待 worker；manager 退出后 worker 的生命周期不受影响 |

---

## 12. 已知限制

- 正在执行的回调无法被抢占：卡住的业务任务、永不返回的 bypass 都会推迟正常关闭（可 Kill）；卡住的 Init / Destroy 无法解救，卡住的 Destroy 永久占一个名额。
  它们由卡死探测报告，但不会被自动处理。
- 回调不得调用 `runtime.Goexit`：worker goroutine 会直接消失，对象留在 map 中无人执行。
- 任务以 `err != nil` 被调用时不得阻塞：阻塞的回调会拖住同一批里排在它后面的错误完成，并泄漏执行它的那个 goroutine。
- halting 期限到达后才到的 stream 消息、以及任何时候业务任务已满时的 stream 消息会被丢弃。
- **批量关闭与客户端重试预算**：关闭中的对象对 `Dispatch` 返回 `ErrHalting`，而客户端的重试预算有限。迁移一批对象时，排在名额队列后面的对象交接时间是
  「排队位置 × Destroy 耗时 / `DestroyConcurrency`」，超过预算的请求会失败。`DestroyConcurrency` 需要按 Destroy 耗时与可接受的交接时间来定。
- **封口之后不再续锁**，停机期间也不再有新的续锁投递。封口后到 `Destroy` 结束的时间超过最后一次成功续锁后的剩余 TTL 时，锁可能过期；
  大批对象同时关闭、名额排队加上慢 Destroy 会消耗这段余量。
- 「`Destroy` 返回」只表示清理步骤已结束或已尝试，不代表远端锁一定已经释放。
- 在途的 bypass 不阻止淘汰：一次持续时间超过空闲阈值的 bypass 执行期间，对象可能被判定为空闲并开始关闭（正常关闭会等它返回）。
- 失败表没有上限，随机 key 需要在业务前侧拒绝；退避与淘汰都是本节点的内存状态，迁移或重启后丢失。
- 迁移、停机、淘汰扫描是 O(N) 的，期间 manager 的其他事件被推迟同样的时间。
