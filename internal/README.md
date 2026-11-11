# internal 设计

`internal/` 只放**仅框架自己用、且不值得进 `algo/` 的小工具**。Go 的 internal 可见性规则
保证它们不会变成对外 API：仓库之外无法 import，因此可以随框架演进自由改签名。

本文说明**为什么这些东西在这里**。各 API 的语义、参数与调用约束见代码注释（`go doc`）。

---

## 1. internal 与 algo 的分界线

仓库里有两处可以放"基础设施"，判断标准只有一条：**这段代码脱离 Hive 还有价值吗？**

```
            reusable outside Hive ?
       yes ───────────┴─────────── no
        │                           │
        ▼                           ▼
  ┌──────────────┐          ┌───────────────┐
  │    algo/     │          │   internal/   │
  │ generic API  │          │ framework API │
  │ own README   │          │ tiny, no doc  │
  └──────────────┘          └───────────────┘
```

| 归属 | 内容 | 特征 |
|------|------|------|
| `algo/` | `container/concurrenthashmap`、`container/hashring`、`container/ringbuffer`、`cache/lru`、`utils/panicwrap`、`utils/ch`、`utils/syncx`、`job/*` | 通用数据结构与算法，接口按通用场景设计，各有独立 README 与基准测试 |
| `internal/` | `evictor`、`ticker`、`keylock`、`metrics`、`fifo` | 只服务框架自身语义，接口按唯一调用方裁剪，改动无需考虑外部兼容 |

容易混淆的例子：`internal/evictor` 和 `algo/cache/lru` 都是 LRU，但前者不存 value、也不执行
淘汰，只回答"现在该踢谁"，是 WorkerManager 的策略助手而非缓存。新增工具时先按上表自问一次，
答案是 "yes" 就去 `algo/` 建子包并补 README，不要留在 `internal/`。

## 2. 子包一览

| 子包 | 谁在用 | 职责 |
|------|--------|------|
| `evictor` | `standards/worker`、`standards/streammgr` | 按数量 / 空闲时间给出淘汰候选清单 |
| `ticker` | `dispatcher`（锁刷新）、`standards/worker`（对象 Tick）、`standards/worker3`（对象 Tick、卡死探测） | 分片 tick 生成器，把周期性工作摊平到时间轴上 |
| `keylock` | `standards/sweep_lock` | 引用计数的 keyed mutex，同 key 互斥、异 key 不竞争 |
| `metrics` | `dispatcher`、`stream` | 框架核心 Prometheus 指标的集中定义 |
| `fifo` | `standards/worker3` | 按需增长、有长度上限、排空时释放大数组的环形 FIFO（每对象邮箱） |

---

## 3. evictor：只给建议，不执行淘汰

数据结构是教科书式的 LRU：双向链表（front = 最近访问，back = 最久未访问）加一个
`map[string]*list.Element`，`Add` / `Remove` 均为 O(1)。

真正的设计取舍在于**它不删任何东西**。`Eviction()` 返回一批 key 就结束了，链表不动；
怎么踢由调用方决定——`standards/worker` 走 `Kick(keys, core.IdleKick)`，让对象走完两段式
销毁并释放分布式锁；`standards/streammgr` 则是关闭 stream。淘汰路径上原本就要做的清理会
顺带调用 `Remove`，条目才真正离开链表。好处有二：evictor 不需要知道被淘汰的是 goroutine、
连接还是别的什么；销毁失败时链表状态也不会被提前改坏，下一轮会再次报出同一批 key。

**淘汰条件是「两者任一满足」**：数量超过 `MaxObjects`，或空闲超过 `MaxIdleTime`（都为 0 表示
不限制）。判定**从链表尾部开始**：尾部最久未访问，一旦某个条目在两个维度上都安全，
它前面的条目必然也安全，可以立即停止扫描。

**`EvictBatch` 限制单轮规模**。没有它，一次配置调小或一波流量退潮会让成千上万个对象在同一
周期内销毁，goroutine 拆除、锁释放、Redis 请求挤成尖峰。限批后淘汰匀速多轮进行，代价只是回收慢一点。

## 4. ticker：把惊群摊平

若所有对象共用一个 `time.Ticker`，每个周期都会有一次"全体唤醒"：N 个对象同时 Tick、
N 把分布式锁同时刷新。`ShardedTicker` 把对象按 hash 分成 `shards` 片，每个 tick 只吐出一个
分片号，一轮 `duration` 走完全部分片，负载被摊成一条平线。

```
one round = duration
|---------------------------------------------------------------|
 ^shard0   ^shard1   ^shard2   ...                        ^shardN
```

**间隔过小时改为「一次 tick 处理多个分片」**（`hashTick`）。分片数常见取值是 377，若
`duration` 为 1 分钟，单片间隔只剩 159ms——定时器反复唤醒的开销开始压过它省下的东西。
所以当 `duration/shards ≤ 1s` 时 `hashTick` 反过来算：让定时器周期回到 2s 量级，一次 tick
连续吐出 `n` 个分片号；为使"一轮仍等于 duration"，分片数向上取整到 `n` 的倍数 `divide`，
多出的槽位在生成时跳过。极端情况 `n >= shards` 时退化为每 `duration` 一次性吐出全部分片。

**channel 满则跳过该 tick**：发送用带 `default` 的 select，缓冲区（`max(shards*2, 128)`）满了
就丢弃这次分片号。阻塞会让生成器被慢消费者拖住，积压的 tick 随后又挤在一起爆发，反而放大问题。
代价是 **tick 属于尽力而为**——消费者卡住时会漏拍，业务不能拿 tick 次数当计时器，需要精确
时间就读 `nowMilli`。`SimpleTicker` 是同一策略的不分片版本。

## 5. keylock：引用计数的 keyed mutex

`Map[K]` 为每个 key 按需创建 `entry{mu, refs}`，最后一个持有者解锁时把条目从 map 删掉，
**空闲时不占内存**。`standards/sweep_lock` 需要按 `(ns, objectKey)` 串行化锁的获取/释放/重试，
key 的取值空间是对象总量级（可达百万），而同一时刻真正在竞争的只有极少数——预分配全量表既
浪费又无从确定容量，按需创建、用完即弃才是合适的形状。

**refs 必须在等待 `e.mu` 之前自增**，且自增与 map 查找同在 `m.mu` 保护下：

```
goroutine A (holder)            goroutine B (waiter)
  m.mu: e = m[k]; refs++ (1)
  e.mu.Lock()   <-- held        m.mu: e = m[k]; refs++ (2)
                                e.mu.Lock()  <-- waits on the SAME entry
  unlock: refs-- (1) != 0
  entry kept in map
```

若 B 改为拿到 `e.mu` 之后才自增，A 解锁时会看到 `refs == 0` 并 `delete(m, k)`；此时 B 仍阻塞在
那个已被摘除的 entry 上，而后来的 C 执行 `Lock(k)` 会新建 entry 并立刻成功——两个 goroutine
同时进入同一个 key 的临界区，互斥失效。先自增就是在 `m.mu` 内声明"这个 entry 还有人要用"。

## 6. metrics：框架核心指标的集中定义处

只放**框架核心路径始终会产生**的指标：Occupy / Destroy / Refresh（`dispatcher`）与 stream
连接数（`stream`）。标准实现（`standards/worker`、`standards/lock`、`standards/streammgr` 等）
的指标定义在各自包内，因为它们是可替换组件，换掉实现就该连同指标一起消失。

统一 `namespace = "hive"`，指标名形如 `hive_object_occupy_total`、`hive_stream_connections`；
全部用 `promauto` 在包初始化时注册进默认 Registerer，业务侧不需要任何接线。

**不用 `objectKey` 做 label**：对象数量可达百万级，每个 key 一条时间序列会直接压垮 Prometheus
（高基数问题）。现有 label 都是有界集合——`ns` 由部署决定，`result` / `type` 是枚举。
需要定位单个对象时应该看日志和 trace，而不是指标。

指标全表与告警建议见根 [README.md](../README.md) §6。

## 7. fifo：为「大多数很浅、少数很深」的队列而设计

`standards/worker3` 给每个对象一个任务队列。对象可达百万级，绝大多数队列里只有零到几个任务，少数热点对象会短暂积压上千个。
固定容量的 channel 要么按峰值预分配（1024 槽约 9KiB，百万对象约 9GB），要么容量太小导致热点对象频繁 `ErrObjectBusy`。

`Queue[T]` 的取舍：

- **首次 Push 才分配**，之后按倍数增长，上限是 `limit`。容量与长度上限分离：上限决定背压，容量只反映实际用量。
  worker3 把 `limit` 设得很大，背压由它自己对业务任务的计数执行（`QueueSize` 只限制业务任务，续锁等维护任务不因队列满被拒）。
- **排空时释放超过 `retain` 的底层数组**。突发之后长期空闲的对象不再常驻峰值大小的数组；稳定浅流量的对象保留一个小数组，
  不会每个任务都重新分配。没有基于计时器的缩容，策略只在 Pop 把队列清空的那一刻判断一次。
- **出队把槽位置零**，队列不会钉住已执行任务的闭包。
- 不加锁：调用方（worker 的 mailbox）本来就要在同一把锁里同时检查封口状态与容量。
  `algo/container/ringbuffer` 是固定容量、满时覆盖的语义，不适合需要背压的邮箱。

