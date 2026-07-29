# algo 设计

`algo/` 是部门共用的基础算法与数据结构库。它随 hive 仓库发布
（`github.com/legamerdc/hive/algo/...`），但**不依赖 hive 的任何框架概念** ——
判断一段代码该不该进来，标准是"脱离 hive 它还有价值吗"。

本文说明**这个库收什么、怎么选、按什么标准入库**。各算法的设计见子包 README，
API 语义见代码注释（`go doc`）。

---

## 1. 定位：与 internal/ 和业务库的两条边界

```
                        reusable outside Hive ?
                   no ──────────┴────────── yes
                    │                        │
                    ▼                        ▼
             ┌─────────────┐          generic algorithm
             │  internal/  │           or data structure ?
             │ framework   │        no ──────┴────── yes
             │   helpers   │         │                │
             └─────────────┘         ▼                ▼
                              ┌─────────────┐  ┌─────────────┐
                              │ own library │  │    algo/    │
                              │ (log/cfg/   │  │             │
                              │  db/redis)  │  │             │
                              └─────────────┘  └─────────────┘
```

**下边界**（对 `internal/`）：只服务框架自身语义、接口按唯一调用方裁剪的工具留在
`internal/`，改签名不需要考虑外部兼容。判断细则见 [internal/README.md](../internal/README.md)。

**上边界**（对独立库）：配置库、日志库、db/redis 封装、以及任何"功能封闭的完整模块"
都不进 `algo/` —— 它们有自己的生命周期和发布节奏。`algo/` 只收**可被组装的零件**。

目前唯一的例外是 `utils/panicwrap` 反向依赖了 `hive/logger`，原因和代价记在它自己的
README 里；新增子包时不要跟随这个先例。

## 2. 子包索引

| 子包 | 解决的问题 |
|------|-----------|
| [cache/lru](cache/lru/README.md) | 经典 LRU 缓存，容量满时淘汰最久未访问项 |
| [cache/sieve](cache/sieve/README.md) | SIEVE 淘汰算法，命中路径无需移动节点，并发友好 |
| [container/concurrenthashmap](container/concurrenthashmap/README.md) | 分片并发哈希表，用分片把锁竞争摊开 |
| [container/hashring](container/hashring/README.md) | 一致性哈希环，节点增减时只搬动少量 key |
| [container/ringbuffer](container/ringbuffer/README.md) | 定容环形队列，支持溢出淘汰与确认机制 |
| [job/keyjob](job/keyjob/README.md) | 同 key 串行、异 key 并发的任务队列 |
| [job/last](job/last/README.md) | 任务去重，只保证最后一次提交被执行 |
| [utils/ch](utils/ch/README.md) | 停机路径上的 channel 工具：信号汇总与队列排空 |
| [utils/panicwrap](utils/panicwrap/README.md) | 信任边界上的 panic 安全网，panic 转 error |
| `utils/syncx` | `ScopedWaitGroup`：带提交窗口的一次性 WaitGroup（见 `go doc`） |

`crypto/`、`distributed_system/` 目前是空目录，占位待填。

## 3. 选型指引

**要并发跑一批任务**，按对顺序的要求选：

```
   need ordering ?
   no ──────────────────────────────────▶ bytedance/gopkg/util/gopool (external)
   per-key serial ──────────────────────▶ job/keyjob   (FIFO within a key)
   only the newest matters ─────────────▶ job/last     (coalesce a burst into one run)
```

无序任务直接使用
[`github.com/bytedance/gopkg/util/gopool`](https://github.com/bytedance/gopkg/tree/main/util/gopool)，
不在本仓库重复维护。注意它没有有界队列、`Close`/`WaitClose` 和严格的并发 cap 保证；
需要这些语义时由调用侧补齐或另行选型。`job/keyjob` 每任务开销明显更高，只在确实需要按
key 串行时用；`job/last` 只适合幂等的全量重算。
需要按 key 互斥而不需要排队时，用的是 `internal/keylock` 而不是 `job/keyjob`。

**要一张并发 map**：写多、key 分布均匀选 `container/concurrenthashmap`；
读远多于写且 key 稳定，标准库 `sync.Map` 更简单。

**要一份缓存**：命中路径竞争激烈选 `cache/sieve`，需要严格 LRU 语义选 `cache/lru`；
只想知道"该淘汰谁"而不想让容器代管数据，那是 `internal/evictor` 的形状。

## 4. 入库标准

`algo` 存在的前提是**游戏重复实现同一批基础算法**：质量参差、坑各踩一遍、
修 bug 要在多个仓库各改一次。统一维护一份的收益只有在「库始终可信」时才成立，
因此下面的门槛一律从严——库一旦膨胀到没人敢改，它就退化成又一份需要绕开的历史代码。

### 4.1 收什么，不收什么

| | 内容 |
|---|---|
| **收** | 通用基础算法与数据结构（LRU、一致性哈希、堆、布隆过滤器…）；多项目共用的业务通用算法（AOI、寻路…）；轻量泛型工具集；从业务组件里抽出来的纯数据结构部分 |
| **不收** | 独立功能库（配置、日志）；中间件封装（db、redis）；任何与具体业务耦合的代码；功能封闭的完整模块 |

「不收」那一列不是因为它们不重要，而是因为它们各自有独立的生命周期和发布节奏——
判断方法见 §1 的两条边界。

### 4.2 三个条件必须同时满足

| 条件 | 含义 |
|------|------|
| 复用性 | 至少 2 个项目组有实际需求（已在用或明确将用） |
| 通用价值 | 经评审讨论认定确有普遍价值，而非一次性需求 |
| 抽象性 | 与业务逻辑解耦，可独立使用的算法或数据结构 |

只满足一处需求的代码应该留在使用方，或按 §1 放进 `internal/`。
「通用价值」不是提交者自评——由中台组织评审、集体讨论通过才算数；
初期集中评审备选算法，稳定之后零星入库在群里过一下即可。

### 4.3 入库时必须交付

- 覆盖边界条件的单元测试；性能敏感的算法另附 Benchmark。
- 一篇 README，写清**为什么这么设计** —— 解决什么问题、边界在哪、并发模型与不变量、
  关键取舍、已知限制与陷阱。使用方式不写在这里，写进包注释和符号注释（`go doc` 可查）。
- 零外部依赖优先：能只用标准库就只用标准库。

缺任何一项都不进——补测试和补文档的成本由提交者承担，不由后来维护的人承担。

### 4.4 兼容性与提交规范

`algo` 随 hive 仓库发布，**不是独立 module**，版本与发布节奏跟 hive 走。
破坏性变更走 `Deprecated:` 标记 + 过渡期，不做无声改签名；使用方通过锁定 hive 版本自我保护。

commit 用 Conventional Commits，scope 取子包名（`feat(lru):`、`fix(hashring):`、
`perf(job):`），破坏性变更显式写 `BREAKING CHANGE:`。这不是形式主义——
出问题时要靠它快速回答「这个 bug 从哪个版本引入、影响哪些子包」。

校验命令在仓库根目录执行，`p=` 传相对根目录的路径（带 `algo/` 前缀）：
`p=algo make lint`、`p=algo make test`，也可以只传子树如 `p=algo/job`。
