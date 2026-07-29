# streammgr 设计

`streammgr` 是 `stream.Client` / `core.ClientStream` 之上的托管层：调用方只给出
`(ns, objectKey)` 和一条消息，连接的建立、重连、空闲淘汰全部由它负责。

本文说明**为什么这么设计**。各 API 的具体语义、参数与调用约束见代码注释（`go doc`）。

---

## 1. 定位与适用边界

| 场景 | 该用什么 | 理由 |
|------|----------|------|
| 按需建立、空闲即可丢弃的短期连接 | `streammgr` | 连接数随业务波动，逐条手工管理成本高 |
| 长期维持、需要精确掌握连接状态和投递结果的连接 | 直接持有 `core.ClientStream` | 托管层拿走了连接对象，也拿走了同步的错误反馈 |

这条边界的根源在 `Send` 是异步的（§3）：托管层用"调用方放弃对单条消息的结果感知"
换取"不用管理连接"。愿意做这笔交换的场景才适合用它。

---

## 2. 双 goroutine 模型

`core.ClientStream.Recv()` 是阻塞调用，无法放进 `select`。因此每条 `managedStream`
用两个 goroutine 协作：主循环负责连接与发送，每条物理连接再配一个临时的 recv goroutine。

```
 main loop goroutine                    recv goroutine (one per connection)
 ───────────────────                    ──────────────────────────────────
 connectWithBackoff
   Connect ── fail ──▶ backoff ──┐
     │ ok                        │
     ▼                           │
 invokeOnConnect ── fail ────────┤
     │ ok  (reset backoff)       │
     ▼                           │
 spawn recv goroutine ──────────────────▶  Recv loop
     │                           │            each msg: touch + OnRecv
     ▼                           │            Recv error / EOF
 select {                        │                 │
   sendQ    -> stream.Send       │                 ▼
   recvDone -> return    ◀──────────────────  close(recvDone)
   ctx.Done -> return            │
 }                               │
     │                           │
     ▼                           │
 <-recvDone, then OnDisconnect ──┘
```

**OnDisconnect 要等 recv goroutine 退出后才调用。** `runConnected` 的 defer 先
`<-recvDone` 再触发 `OnDisconnect`，这保证了这条连接上所有 `OnRecv` 都已返回。
否则用户在 `OnDisconnect` 里做的清理可能被一条迟到的 `OnRecv` 复活，用户又没有任何
办法察觉这种交错。

**handler 是每连接一个。** `OnConnect` 在每次（重）连成功后被调用并返回一个新的
`ClientHandler`，连接内状态（握手结果、序列号）随连接自然消亡，用户不需要在
`OnDisconnect` 里手工重置。`OnConnect` 在队列开始投递**之前**调用，所以用户在其中
发出的握手/订阅消息一定排在积压的业务消息前面。

---

## 3. Send 异步的语义代价

`Send` 只做入队：非阻塞写 `sendQ`，队列满返回 `ErrQueueFull`，Manager 已停返回
`ErrManagerClosed`，其余返回 `nil`。**`nil` 只表示入队成功，不表示送达。**

因此需要两个补偿机制：

- **SendErrorHandler** 是投递失败的唯一出口（`ErrMessageExpired` / `ErrStreamClosed`）。
  默认实现打一条 Warn 日志——沉默丢弃比丢弃更糟。
- **TTL**（§4）负责让积压的消息在变得无意义之后自己消失。

`ErrQueueFull` 是唯一的背压信号，队列容量默认 `defaultSendQueueSize=128`。

**`data []byte` 入队时不复制。** `Send` 返回后调用方不得再修改这块内存，否则实际发送时
读到的是被改写的数据。这条契约换来的是零拷贝的转发路径，对以转发为主的网关型调用方
是实打实的收益。

---

## 4. 消息有效性用 TTL 而不是 ctx.Err()

fire-and-forget 的调用方没有自然的 cancel 时机：`Send` 立刻返回，没有"完成"信号，
也就没有 `defer cancel()` 的落点。用 `context.WithTimeout` 包一层要么在 `Send` 返回后
立刻取消（消息还没发出去就被判无效），要么干脆泄漏。

所以有效期用 `sctx` 里的一个秒级 unix deadline 表示：`WithDefaultTTL` 在 `Send` 时打上，
出队时 `isMsgExpired` 检查。deadline 已经存在时不覆盖，调用方可以用
`sctx.WithStreamDeadline` 为单条消息指定不同的有效期。不配 TTL 则消息永不因时间过期。

---

## 5. 队列在重连中存活，pending 优先重投

`sendQ` 挂在 `managedStream` 上而不是挂在连接上，所以重连期间 `Send` 照常入队，
连上之后继续投递——这正是"托管"的意义所在。

**pending 暂存一条消息。** 主循环从队列取出、但 `stream.Send` 失败的那一条被存进
`pending`，重连成功后先于队列重投。它恰恰是最可能"卡在断连瞬间"的那条，不单独救回来
就会被静默丢掉。`pending` 只需要一个槽位：主循环是单 goroutine，同一时刻最多只有一条
消息处于"已出队、未确认"的状态。

主循环退出时 `drainQueue` 把 `pending` 和队列里剩下的全部以 `ErrStreamClosed`
交给 `SendErrorHandler`，不静默丢弃。

---

## 6. 重连退避

指数退避 + ±25% jitter，初值 `defaultReconnectInitial=200ms`，上限
`defaultReconnectMax=5s`。jitter 用来打散惊群：一个服务端实例重启会让挂在它上面的
所有 stream 同时断开，没有 jitter 它们会在同一毫秒一起重连。

**退避在握手完成之后才重置**，而不是在 `Connect` 返回之后。`resetBackoff` 位于
`invokeOnConnect` 成功之后：如果服务端能建连、但每次 `Header()` 或 `OnConnect` 都失败，
退避继续增长，不会退化成紧循环。

退避等待可被 ctx 取消打断，所以 `Remove` / `Stop` 不会被一次 5s 的等待拖住。

---

## 7. 没有应用层锁

Manager 侧靠 `ConcurrentHashMap` 分桶，`managedStream` 侧靠 `atomic.Bool` 的 CAS：

- `managedStream` 的可变状态（`state` / `pending` / `currentBackoff`）只被主循环 goroutine
  写，天然无竞争。
- 关闭路径有三个来源（`Remove` / evictor / `Stop`），`close()` 用 CAS 保证 `cancel`
  只发生一次、`done` 只关闭一次，且返回值告诉调用者"这一次是不是真正的关闭者"。
- **`Send` 走 `GetOrSetAndDo`**，把"查/建 + touch + 入队"合并成一次桶内原子操作。
  拆成 `Get → (miss) → Set → enqueue` 三步的话，两个并发 `Send` 可能各创建一条 stream，
  或者把消息投进一条刚刚被淘汰的 stream 里而它再也不会被处理。

代价是 `set` 和 `do` 在持有桶锁期间执行，必须快——它们做的正好只有构造对象、
一次 evictor 更新和一次非阻塞 channel 写。

---

## 8. 空闲淘汰

**touch 语义：`Send` 和收到消息都算活跃。** `recvLoop` 每收到一条消息就 touch 一次，
所以"客户端沉默但服务端在推"的连接不会被误淘汰。

**evictor 只看最后活跃时间，不看队列里还剩多少消息。** 这是有意的：队列非空但长时间
既无新 `Send` 也无任何接收，说明这条连接本身已经不健康，留着它并不能把消息送出去；
淘汰后队列走 `drainQueue` 交给 `SendErrorHandler`，比无声堆积更容易被发现。

默认 `defaultEvictInterval=1min` 扫一次，每轮最多 64 个候选（`evictor.Config.EvictBatch`）。
不配 `WithMaxIdleTime` 就完全不启动淘汰 goroutine，一分钟一次的空转也省掉。

淘汰用 `LoadAndDeleteIf`，把 `close()` 本身当作删除条件：CAS 决定了这一轮淘汰是不是
真正的关闭者，只有它才递减 gauge 并计 evict 指标。键不存在或已被别的路径关掉时，
只把 key 从 evictor 里摘掉。

---

## 9. 停止顺序

`Stop` 的次序是：置 `closed`（后续 `Send` 立即 `ErrManagerClosed`）→ cancel 根 ctx →
**先等 evict goroutine 退出** → 再遍历关闭所有 stream。

先等淘汰再关闭，是为了让关闭遍历独占：否则一轮正在进行的淘汰会和关闭遍历同时对同一批
stream 调 `close` 并删除条目，指标的加减也会错乱。

最后等所有 `done`，上限 10s，超时只打 Warn——一条卡在后端调用上的 stream 不应该让整个
进程停不下来。`Remove` 则是同步的：它等到 `done` 关闭才返回，所以返回后可以安全假定
该 `(ns, objectKey)` 不再有任何回调在跑。

---

## 10. 观测

指标以 `ns` 为唯一标签：`objectKey` 的基数可达百万级，不能进 label。指标清单见根
[README.md](../../README.md) §6.2。

`hive_streammgr_send_queue_full_total` 持续增长说明队列容量或消费速度不匹配；
`hive_streammgr_reconnect_total` 与 `hive_streammgr_evict_total` 一起看，可以区分
"连接不稳定"和"业务本来就稀疏"。
