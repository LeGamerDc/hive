# standards/picker 设计

`standards/picker` 提供四种给**无状态服务**用的 gRPC 路由策略
（`x_round_robin` / `x_random_first` / `x_ketama` / `x_specify`）。
它们只决定"这次请求发到哪个进程"，不参与对象唯一性，也不持有任何跨请求的对象状态。

本文说明**为什么这么设计**。各 API 的语义、参数与调用约束见代码注释（`go doc`）。

---

## 1. 与 balancer 的分工

`balancer` 包里的 `x_stateful_ketama` 是**有状态服务专用**的 picker，本包的四种不是它的变体：

| | `balancer` 的 stateful_ketama | `picker` 的四种策略 |
|---|---|---|
| 对象缓存 | 有：`objectKey → RegisterKey` 的 LRU，命中即复用上次选点 | **无**，每次 Pick 都重新算 |
| 重试语义 | 感知 `context.IsRetry`，重试时绕过缓存重新选点 | 不感知，本来就没有缓存可绕 |
| Migrating 节点 | 从环和 hostID 索引里剔除，但**保留在缓存查找表**中，让已存在的对象继续被原节点服务直到迁移完成 | 从**所有**查找路径中剔除 |
| 定位 | 对象唯一性链条的一环，选错节点由服务端 `ErrWrongNode` 纠正 | 纯负载均衡，选错只是分布不均 |

本包不做缓存，是因为无状态服务里"同一个 key 一定要落到同一个进程"不是正确性要求，
最多是缓存命中率的优化。一致性哈希本身就把节点变更的影响限制在少数 key 上，
再加一层缓存只会带来"缓存里的节点已经下线"这类需要额外处理的状态。

---

## 2. 四种策略

| 策略 | 名称 | 选点依据 | 代价 | 适用场景 |
|------|------|----------|------|----------|
| RoundRobin | `x_round_robin` | 原子计数器取模 | 一次原子加 | 默认选择，请求均匀铺开 |
| RandomFirst | `x_random_first` | 首次随机，之后粘住 | 每次 Pick 一把互斥锁 | 希望连接集中到单个节点，但节点消失时能自动换 |
| Ketama | `x_ketama` | routeKey 一致性哈希 | 环上二分查找 | 无状态但希望提高进程本地缓存命中率 |
| Specify | `x_specify` | context 里的 hostID | 一次 map 查找 | 精确投递到指定进程 |

```
      RoundRobin                 Ketama                      Specify
  req1 ──► Host A          routeKey "u:1" ──┐          WithHostID("node-2")
  req2 ──► Host B          routeKey "u:1" ──┼──► Host B        │
  req3 ──► Host C          routeKey "u:9" ──┘──► Host A        ▼
  req4 ──► Host A          (no routeKey)   ──► ErrNoBalanceKey Host node-2
```

**RandomFirst 的 sticky 粘在 PickerBuilder 上，不是 picker 上。**
`PickerBuilderInit.Init()` 在 balancer 创建时调用一次（每个 `grpc.ClientConn` 一次），
而 `Build()` 在每次连接状态变化时被调用、产出一个新 picker。sticky host 存放在 builder 里，
因此**跨 picker 重建保持不变**。这意味着：

- 一个 ClientConn 上的所有请求集中到同一个进程；不同 ClientConn 各自随机，整体仍是分散的。
- sticky 只在该 host 从新一批 host 集合中**消失**（下线，或进入 Migrating）时才被清空并重新随机。
  host 还在集合里、只是连接不 Ready 时，Pick 继续返回它并给出 `ErrRetry` —— **不会换节点**。
  换句话说 sticky 应对的是"节点没了"，不是"节点抖了一下"。

Ketama 使用 `hashring.NewWeightedConsistentHash`，key 取 `RegisterKey()`，
每单位权重的虚拟节点数 `hashring.DefaultReplicas = 512`，协议为 `xxhash64-framed-v2`。
权重经 `provider.NodeWeight` 归一化，缺失或零为 1。相同成员和权重会与有状态侧、服务端得到
相同映射；节点发现的不同步仍可能使当时的成员视图不同。成员及权重未变时，Builder 通过
`Rebind` 复用点数组，只生成包含最新连接状态的值表，旧 Picker 保持独立。

---

## 3. hostID 定向：四种策略共享的一条快路径

`common.go` 的 `hostIDPicker` 是一张 `hostID → 连接` 的表，四种策略在 `Build` 时都会填它，
`Pick` 的第一件事都是 `pickFromContext`：

```
   Pick(info)
      │
      ├─ hostID := GetHostID(ctx)
      │      │
      │      ├─ "" ──► handled=false ──► fall through to the strategy
      │      │                           (Specify: ErrNoHostID)
      │      └─ found?  no ──► ErrHostIDNotFound
      │                yes ──► pickResult()
```

hostID 的取值规则是**优先 `provider.NodeIDI.ID()`，节点未实现该接口时回退 `RegisterKey()`**。
分成两级是为了兼容：`RegisterKey` 是注册中心里的 key，天然唯一但由部署方式决定；
业务想用自己的逻辑 ID（如 `room-svc-3`）时实现 `NodeIDI` 即可，无需改动注册路径。
表用替换语义写入（后来者覆盖），前提是发现层保证同一时刻一个活跃 hostID 只对应一个进程。

`Specify` 与其余三种的差别只在**没带 hostID 时怎么办**：Specify 返回 `ErrNoHostID`
（它没有别的选点依据），其余三种回落到各自的默认策略。所以
"带 hostID 就定向、不带就走默认"对 RoundRobin / RandomFirst / Ketama 都成立。

---

## 4. Migrating 节点：一律排除，hostID 也不能绕过

四个 `Build` 里的循环结构完全一致：拿不到 host 属性的 SubConn 跳过，`host.IsMigrating()` 的跳过，
**然后**才写进 `hostIDs` / 环 / 候选切片。因为剔除发生在填表之前，
指定 hostID 也无法把请求送到迁移中的节点，只会得到 `ErrHostIDNotFound`。

这是与有状态 picker 的关键差异：有状态侧必须让已有对象在迁移窗口内继续被原节点服务，
所以缓存查找表保留了 Migrating 节点；无状态侧没有"已有对象"这回事，
迁移中的节点唯一正确的处理就是不再给它发新请求。

如果剔除后一个可用节点都不剩，`Build` 直接返回 `ErrNoValidConn` 的错误 picker，
而不是返回一个会 panic 或空转的 picker。

---

## 5. 连接状态是 Build 时刻的快照

`pickerConn` 保存的是 `Build` 时的 `connectivity.State`，`Pick` 不再实时查询：

- `Ready` → 返回该 SubConn；
- `Idle` → 调 `Connect()` 触发**懒连接**，本次返回 `ErrRetry`；
- 其余状态 → 直接 `ErrRetry`。

状态变化会驱动 balancer 重建 picker（带防抖），所以快照的陈旧窗口很短。
懒连接的完整机制见 [balancer/README.md](../../balancer/README.md)。

---

## 6. 错误语义

| 错误 | gRPC code | 何时出现 | 客户端行为 |
|------|-----------|----------|------------|
| `balancer.ErrRetry` | `Unavailable` | 选中的连接尚未 Ready（含 Idle 触发懒连接） | 可重试，等待连接建立 |
| `grpcbalancer.ErrNoSubConnAvailable` | — | `Build` 时一个 SubConn 都没有 | gRPC 内部阻塞等待下一个 picker |
| `balancer.ErrNoValidConn` | `Internal` | 所有节点都在 Migrating，或都没有 host 属性；Ketama 环上取不到值 | **不重试**，需人工关注 |
| `balancer.ErrNoBalanceKey` | `Internal` | Ketama 未携带 routeKey | **不重试**，调用方漏设 routeKey |
| `ErrNoHostID` | `Internal` | Specify 未携带 hostID | **不重试**，调用方用错策略 |
| `ErrHostIDNotFound` | `Internal` | 指定的 hostID 不存在或该节点在 Migrating | **不重试**，由业务决定改投他处 |

只有 `ErrRetry` 是 `Unavailable`，因而是框架里唯一会被
`NodeErrRetryUnaryInterceptor` 自动重试的 pick 错误（判定见根 [README.md](../../README.md) §5）。
其余四个都是 `Internal`：它们表示**调用方参数错误或集群无可用节点**，
重试只会放大问题，必须让调用方立刻看到。

Ketama 之所以在缺 routeKey 时报错而不是退化成随机选点，是同一个理由：
选了 `x_ketama` 却不给 key，几乎一定是调用方忘了注入 context，
静默退化会让"哈希路由生效了"这个假设在压测通过之后才在线上暴露。
