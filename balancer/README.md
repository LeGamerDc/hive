# balancer 设计

`balancer` 是客户端的路由决策层：把 resolver 送来的节点列表变成一致性哈希环，
再按每次调用 ctx 里的 hostID / objectKey / routeKey 选出目标连接。它决定请求**去哪个节点**，
不关心到了节点之后发生什么。

本文说明**为什么这么设计**。各 API 的具体语义、参数与调用约束见代码注释（`go doc`）。

---

## 1. 为什么不用 grpc-go 的 base balancer

`xBalancer`（`balancer.go`）是 `balancer/base` 的替代品，因为后者有三处不满足 Hive 的需要。

**1）Picker 之间需要共享状态。** `base.PickerBuilder` 每次状态变化都被重新 `Build`，
Picker 是一次性的。但 Hive 的对象→节点缓存必须**跨 Picker 存活**（否则每次节点抖动都清空缓存）。
解法是多引入一层 `PickerBuilderInit`：`Init()` 在每条 ClientConn 构造 balancer 时调用一次，返回的 `PickerBuilder`
持有长期状态（`statefulKetamaPickerBuilder.pickerCache` 和 `lastRing`），后续每次 `Build`
创建独立的连接值表。成员身份和权重不变时通过 `Rebind` 复用只读环拓扑，不修改旧 Picker。
对应地，`xBalancer.Close()` 会探测 `PickerBuilder` 是否实现了 `Close()` 并调用它，
让缓存的后台清理 goroutine 随连接一起退出。

**2）懒连接。** base balancer 在 `UpdateClientConnState` 里对每个新地址立刻 `Connect()`。
在有状态集群里这意味着每个客户端都和**全部**节点建连——节点数一大就是 N×M 条空闲连接。
`xBalancer` 只 `NewSubConn` 不 `Connect`，把 `scStates` 初始化为 `Idle`；真正的连接发生在
`connState.pickResult()`：被 Pick 到且处于 `Idle` 才调 `Connect()`，并返回 `ErrRetry`
（`codes.Unavailable`，可重试）让这次调用重来。

懒连接反过来约束了 `setState()`：它只返回 `Ready` 或 `TransientFailure` 两个值，
且只要有任意一个 SubConn 不处于 `TransientFailure` 就算 `Ready`。这不能改成"至少一个 Ready"——
`regeneratePicker` 在 `TransientFailure` 分支装的是 `base.NewErrPicker`，
真正的 ketama picker 根本不会被安装；而全 Idle 恰恰是懒连接的初始状态，
于是 Pick 永远跑不到、`Connect()` 永远不被调用、SubConn 永远停在 Idle——死锁。

**3）属性更新不能重建连接。** 节点信息（`provider.NodeEntryI`）通过
`resolver.Address.BalancerAttributes` 传进来（见 [resolver/resolver.go](../resolver/resolver.go)），
其中 `IsMigrating()` 会在优雅缩容时翻转。而 gRPC 的 `AddressMapV2` **在 key 里忽略
BalancerAttributes**，base balancer 因此看不到"只有属性变了"这类更新
（[grpc-go#7124](https://github.com/grpc/grpc-go/issues/7124)）。

`xSubConn` 把最新属性单独存在 SubConn 旁边：地址已存在时只覆盖 `BalancerAttributes`，
`regeneratePicker` 再把它重新盖回 `addr.BalancerAttributes` 后交给 `Build`。
效果是**属性变化只重建 Picker，不动连接**——一个节点进入 migrating 时，
已建立的 RPC 连接和 stream 全部保持存活，只是新请求不再哈希到它。

---

## 2. VipLast：哪些更新可以被合并掉

Picker 重建走 `last.VipLast`（[algo/job/last](../algo/job/last/README.md)）而不是直接调用，
因为节点批量变更时 `UpdateSubConnState` 会连珠炮式触发，每次都重建视图没有意义。
真正需要改变拓扑时，每单位权重默认生成 512 个虚拟节点；只有连接状态或节点值变化时则复用拓扑。

区分 VIP 与普通的依据是**这次更新有没有带回调**：

| 来源 | 通道 | 语义 |
|------|------|------|
| SubConn 状态变化（`regeneratePicker(nil)`） | `Do` | 普通更新，只覆盖待处理的普通更新 |
| resolver 地址更新且注册了回调（`cb != nil`） | `DoVip` | VIP，覆盖 VIP 槽并**清空**待处理的普通项 |

回调由 `resolver.RegisterWithCallback` 注入，表示该任务对应的节点快照已用于发布 Picker，
是允许合并中间更新的快照通知，不是完整的发现事件记录。**新的 VIP 会覆盖尚未执行的旧 VIP，
因此旧快照的回调可能不执行**；已开始执行的任务不被替换。

VIP 清掉的普通任务只表示更旧的状态快照。反过来，普通 SubConn 更新不清 VIP 槽，
不会吞掉待执行的最新快照回调。回调必须快速返回，避免阻塞后续 Picker 更新。

---

## 3. Pick 的三级优先级

`statefulKetamaPicker.Pick`（`stateful_ketama.go`）按顺序尝试三条路径：

```
Pick(info)
  │
  ├─ ctx has hostID?  ──▶ hostIDs[hostID]      (miss -> error, no fallback)
  │
  ├─ routeKey == ""   ──▶ ErrNoBalanceKey
  │
  ├─ not a retry, cache hit on objectKey?
  │        └─ hostMap[cachedRegisterKey]  ──▶ pick
  │
  └─ consistentHash.PickByKey(routeKey)  ──▶ pick + write cache
```

**hostID 命中失败不回落**到哈希环。定向连接（如 host 级 stream）的语义是"就要这个节点"，
悄悄换一个节点比报错危险得多。

**hostID 的解析规则**：节点实现 `provider.NodeIDI` 时用 `ID()`，否则回退到 `RegisterKey()`
（`statefulHostID`）。回退只为兼容尚未实现 `NodeIDI` 的旧节点——一旦实现，
就不再接受用 `RegisterKey` 定向。

**Migrating 节点不进 `hostIDs` 索引**，因此显式 hostID **不能**绕过迁移隔离。这是有意的：
迁移隔离的目的是让节点上的对象自然流失，开一个后门就失去意义。

---

## 4. 三个 key 各司其职

| key | 角色 | 出现位置 |
|-----|------|----------|
| `routeKey` | 哈希输入，决定落在环上哪个位置 | `ch.PickByKey(routeKey)` |
| `objectKey` | 缓存键，标识"哪个对象" | `pickerCache.Get/Add` |
| `RegisterKey` | 缓存值 / `hostMap` 索引，标识"哪个节点注册实例" | `h.host.RegisterKey()` |

哈希用 routeKey 而缓存用 objectKey，因为二者的语义不同：routeKey 决定**归属**
（多个对象可以共享一个 routeKey 以强制同机），objectKey 才是**被缓存的实体**。
用 routeKey 做缓存键会让共享 routeKey 的对象互相覆盖彼此的缓存项；
用 objectKey 做哈希键则直接破坏"同 routeKey 同节点"的约定。
ctx 没给 objectKey 时才退化为 `objectKey = routeKey`。

缓存值存 `RegisterKey` 而不是 `*hostConn` 指针，是因为 Picker 会被反复重建——
指针会立刻悬空，而 `RegisterKey` 是跨重建稳定的注册身份。这也是 `hostMap` 必须按 `RegisterKey`
索引（而不是按逻辑 hostID）的原因：它专门服务缓存回查。

**`hostMap` 包含 migrating 节点，`hostIDs` 和哈希环不包含。** 缓存命中一个已进入 migrating
的节点时仍然投递过去——对象还在那儿运行，直接送达比强行重新哈希到新节点更快；
真正的迁移由服务端返回 `ErrWrongNode` 后的重试完成。

---

## 5. 重试为什么绕过缓存

`context.IsRetry(ctx)` 为真时跳过缓存直接走哈希环。重试的**唯一来源**是上一次请求失败，
而最常见的失败恰恰是 `ErrWrongNode` / `ErrObjectMoved` —— 意思就是"缓存里那个节点是错的"。
继续读缓存会让重试原地打转直到耗尽次数。绕过缓存后哈希环给出当前视图下的正确答案，
并顺带用新结果覆盖缓存。

客户端侧由 `middleware/client` 的重试拦截器打上 `WithRetry` 标记；
`stream.Client.Connect` 也一律带这个标记，因为连接建立本身就该用最新视图。

---

## 6. 缓存淘汰

缓存基于 `algo/cache/lru` 的淘汰算法（它只提供"按最久未使用顺序遍历"，容量与 TTL 策略由使用方定），
后台 goroutine 每 **1 分钟**扫描一次，参数见 `stateful_ketama.go`：

| 常量 | 值 | 作用 |
|------|-----|------|
| `checkCountPerRound` | 1000 | 单轮最多淘汰 1000 项，摊平尖峰 |
| `maxCacheCount` | 6000 | 超出这个量的部分无条件淘汰（先淘汰最久未用的） |
| `maxCacheTimeMs` | 30×60×1000（30 分钟） | 未超量时按闲置时长淘汰 |

遍历按 LRU 顺序，一旦遇到不该淘汰的项就 `stop`——因为后面的只会更"新"，继续扫是浪费。
`Get` 会刷新 `ts`，所以活跃对象不会被 TTL 淘汰。

缓存丢失不影响正确性，只是多一次哈希计算：它是**性能优化**而非路由权威。
真正的权威是一致性哈希环 + 服务端的 `Occupy` 校验。

---

## 7. 与服务端环必须算出同一个结果

客户端 Picker 和服务端 `hashring` 用的是**同一个** `hashring.NewWeightedConsistentHash`、
同一个 `DefaultReplicas = 512`、同一个 `xxhash64-framed-v2` 协议，
通过 `provider.NodeWeight` 读取相同权重，并且都以 `RegisterKey` 作为环上的 key、
都排除 `IsMigrating()` 的节点。任何一侧偏离，客户端就会持续把请求送到会返回 `ErrWrongNode` 的节点上。

细节见 [hashring/README.md](../hashring/README.md)。无状态的路由策略（随机、轮询、指定）
见 [standards/picker/README.md](../standards/picker/README.md)。
