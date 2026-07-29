# hostmgr 设计

`hostmgr` 托管**节点级**（host 级）的 `core.ClientStream` 连接：调用方给出 hostID
和一条消息，连接的建立与重连由它负责。

本文说明**为什么这么设计**。各 API 的具体语义、参数与调用约束见代码注释（`go doc`）。

它与 [streammgr](../streammgr/README.md) 同构——双 goroutine 模型、`OnDisconnect`
等 recv goroutine 退出、TTL 有效期、pending 重投、指数退避 + jitter、`GetOrSetAndDo`
的无锁模型，全部一致，不在此重复。**本文只写差异。**

---

## 1. 寻址单位是进程，不是对象

`Send(ctx, hostID, ...)` 把 hostID 注入 ctx（`sctx.WithHostID`），balancer 的
`statefulKetamaPicker` 见到 hostID 就直接命中该节点的连接，完全跳过 routeKey 哈希。
因此 hostmgr 没有 `SendOption`，也没有 `WithRouteKey`：hostID 已经唯一决定了目标，
路由键无处可用。

服务端一侧，`stream.Server` 按 ctx 里有没有 `ObjectKey` 挑 connector。hostmgr 建的连接
不带 `ObjectKey`，于是走 `hostConnector`——它由使用方在 `BindStreamServer` 时提供，
通常不是 Dispatcher。这条路径**不经过对象唯一性协商，也没有 worker 的串行执行保证**，
host stream 的 handler 必须自己保证并发安全。见 [stream/README.md](../../stream/README.md)。

---

## 2. 没有空闲淘汰

host 连接是集群拓扑的一部分：节点在，连接就应该在。空闲只说明此刻没有消息，不说明这条
连接没用；淘汰它换来的是下次发消息时的一次冷启动延迟，而节省的资源是常数级的。

所以 hostmgr 里没有 evictor，没有 `WithMaxIdleTime` / `WithEvictInterval`，`recvLoop`
收到消息也不需要刷新任何时间戳。连接的生命周期改由拓扑事件驱动：节点下线时调用方
`Remove(hostID)`，进程退出时 `Stop` 一起收掉。

这也顺带去掉了 streammgr 里"先等 evict goroutine 退出再关闭 stream"的顺序约束，
`Stop` 直接遍历关闭即可。

---

## 3. 队列更大，分桶更小

| | streammgr | hostmgr |
|---|---|---|
| `defaultSendQueueSize` | 128 | **2000** |
| `defaultHashMapBuckets` | 64 | **17** |

一条 host stream 承载的是整个节点方向的流量，而且没有第二条同类连接能分担，队列小会让
一次短暂抖动直接变成 `ErrQueueFull`。反过来，key 的数量是集群节点数量级（几十到几百），
分桶数没必要按对象数量级设置。

---

## 4. 指标没有标签

一条 host 连接服务所有业务，与 ns 无关，所以 `hive_hostmgr_*` 全部是无标签的
Gauge / Counter（streammgr 则以 `ns` 为标签）。清单见根 [README.md](../../README.md) §6.2。

---

## 5. Iterate：为广播而存在

`Iterate` 把每个 hostID 和**绑定到该 stream 的 enqueue 函数**交给回调，这就是广播原语。

交出去的是 `enqueue` 而不是同步发送，是为了让广播保持与 `Send` 一致的非阻塞语义：
否则一个卡住的节点会拖住整轮广播，而广播恰恰是最不能被单点拖慢的操作。代价是每个 host
的失败相互独立（各自返回 `ErrQueueFull`），调用方自己决定跳过还是记录。

回调返回 `false` 停止遍历。遍历在桶锁内进行，回调必须快——不要在里面做序列化以外的工作，
更不要反过来调用 `Remove` / `Stop`。
