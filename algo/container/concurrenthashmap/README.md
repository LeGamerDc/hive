# concurrenthashmap 设计

`concurrenthashmap` 是一张分片加锁的并发泛型哈希表：key 按 `Hash()` 落到固定数量的 bucket，
每个 bucket 一把 `sync.RWMutex`，不同 bucket 的读写互不阻塞。

本文说明**为什么这么设计**，API 语义见代码注释（`go doc`）。

---

## 1. 为什么不用 sync.Map

先说清楚**不是**为了裸读写更快。Go 1.24 起标准库把 `sync.Map` 换成了 HashTrieMap，
在本仓库自带的 `BenchmarkVsSyncMap_*` 里它每一项的延迟都更低，读路径快到 8 倍
（实测数字见 §7）。本包存在的理由是另外三条：

**1）泛型强类型，写路径零分配。** `sync.Map` 的 key/value 是 `any`，存 int 之类的值类型
每次写入都要装箱（同组基准里 `Store` 是 63 B/2 allocs，`LoadOrStore` 是 15 B/1 alloc），
本包全程 0 allocs。对象量大、写入频繁时这笔分配比那点单次延迟更要命。

**2）组合原子操作。** 这是真正不可替代的部分。`sync.Map` 能做的是"取一个值出来"，
之后值随时可能被删；它没法表达"确认 key 存在的同时对 value 做一件事"。本包把回调塞进锁内：

| 方法 | 表达的原子语义 |
|------|----------------|
| `GetAndDo` | 存在则对它做点什么；执行期间它不会被删 |
| `GetOrSetAndDo` | 不存在就创建，创建后立刻使用，中间没有窗口期 |
| `LoadAndDeleteIf` | 满足条件才取走 |
| `Filter` | 边遍历边删 |

`GetOrSetAndDo` 是框架 worker 模式的地基：新建 worker 和向它投递第一个任务必须原子，
否则 worker 可能在被使用前就已被淘汰。`standards/worker`、`standards/streammgr`、
`standards/hostmgr` 都建在它上面。

**3）分片可见。** `BucketCount()` + `IterateBucket(i)` 让调用方能把一次全量遍历摊到时间轴上，
每次只锁一个分片。百万级对象做定时巡检时，这是"不制造尖峰"和"卡住整张表几百毫秒"的区别。
`sync.Map.Range` 给不了这种粒度。

## 2. 分片结构

```
                key.Hash() % bucketCount
                          |
      +-------+-------+---v---+-----------+-------+
      | bkt 0 | bkt 1 | bkt 2 |    ...    | bkt n |
      +-------+-------+-------+-----------+-------+
        RWMutex RWMutex RWMutex           RWMutex
        map[K]V map[K]V map[K]V           map[K]V
```

`Hash()` 只用来选桶，桶内仍按 `==` 查找，所以哈希冲突不会导致错误，只会让分布变差。
预定义的整数 key（`Int64Key` / `Int32Key` / `UintKey`）都先过一遍雪崩混合函数
（Thomas Wang / Bob Jenkins）再返回：路由是 `Hash() % bucketCount`，
连续或定步长的 ID 直接取模会成片压在少数几个桶上。`StrKey` 使用 xxHash64 的低 32 位，
通过仓库已有的 xxhash 依赖直接计算字符串，不产生堆分配。它改善了字符串低位的混合：
旧 FNV-1a 在 64/256 桶下，会把仅字母大小写不同的同长度字符串集中到少数几个桶。

`Hash() uint32` 的接口保持不变，但 StrKey 的具体 hash 值和桶归属发生变化；
桶归属不是持久化协议，进程内的 map 在构建后使用相同实现路由。自定义 Key 和整数 Key
的算法不变。此 hash 用于分片，不提供密码学或抗恶意输入保证。

Key 契约比泛型约束里能表达的 `comparable` 更严格：

- K 必须是具体、自反的类型，即任意合法 key 都满足 `k == k`。禁止 NaN 以及包含
  NaN 的 struct/array；它们会生成无法再次查找或删除的 map 条目。
- 禁止把接口类型作为 K 来承载动态 key。动态值可能是 slice、map、func 等不可哈希
  类型，底层 Go map 会在运行时 panic；即使当前动态值可哈希，也不应依赖这种用法。
- 若 `a == b`，则必须有 `a.Hash() == b.Hash()`，否则相等 key 会被路由到不同 bucket。
  `Hash` 还必须稳定、无副作用，并允许多个 goroutine 并发调用。

**分片数固定，不 rehash。** 桶数创建时定死，每个桶的 Go map 各自独立扩容。
好处是路由是纯计算、没有版本迁移，也不需要读路径承担 rehash 的复杂度；
代价见 §5。建议取 `runtime.GOMAXPROCS(0) * 8`：按**并发度**而不是元素数量来选，
桶太少退化成全局锁，桶太多只是白占内存。

## 3. 锁粒度

| 方法 | 锁 |
|------|-----|
| `Get`、`Iterate`、`IterateBucket`、`Len` | 分片读锁 |
| `Set`、`Delete`、`Swap`、CAS 系列、`LoadAndDelete*`、`Filter` | 分片写锁 |
| `GetOrSet` | 先读锁探测，未命中升级为写锁并 double check |
| `GetAndDo`、`GetOrSetAndDo` | 分片写锁 |

`GetAndDo` 明明只是"读到就用"，却取写锁而非读锁——这是有意的。
读锁允许多个 `do` 并发跑在同一个 value 上，而 `do` 的典型形态就是改动 value
（投递任务、更新字段）。用写锁让同一 key 上的 `do` 之间也互斥，
调用方就不必再为 value 自备一把锁。

这里的 V 仍然按值传给回调：指针、map、slice 等可以借此修改其引用的对象；
int、struct 等值类型只会修改副本，不会自动写回 map。要替换值请使用 `Set`、`Swap`
或 CAS 系列方法。

`GetOrSet` 的 double check 在写锁内完成，所以并发调用时创建函数只会真正执行一次，
不会出现"造了两个只留一个"的浪费。

## 4. 回调在锁内执行：约束与补偿

所有回调都在持有 bucket 锁时调用，因此**必须快速返回、不能阻塞、不能回调本 map**，
否则死锁（`sync.RWMutex` 不可重入）。

这不是没做完，而是取舍：可重入锁会让每次加锁都要查持有者，复杂度和开销都上一个台阶，
而真实需求几乎都是"读到值的同时干一件确定的小事"。所以本包的做法是
**把常见的复合语义直接做成方法**（§1 那张表），而不是开一个"在锁内执行任意代码"的通用口子。

## 5. 复杂度与不保证的东西

单 key 操作（`Get`/`Set`/`Delete`/`Swap`/CAS/`GetOrSet`/`GetAndDo`/`GetOrSetAndDo`）均为 O(1)，
`Iterate`/`Filter` 为 O(n)，`Len` 为 O(buckets)。空间 O(n + buckets)。

**没有全局快照。** 加锁粒度是单个分片，所以任何跨分片操作都不是原子的：

- `Len()` 是**近似值**——逐桶累加，统计到后面时前面可能已经变了，
  返回的数字未必对应任何一个真实存在过的瞬间。适合做水位控制和监控，别拿它做相等性断言。
- `Iterate` / `Filter` 遍历期间其他分片可自由增删，元素可能被漏掉或多看到。
- `LoadAndDeleteAll` 同理，只适合已经停止写入的场景（关闭、整体重建）。

需要真正的全局一致性，就得在业务层再加一把锁——那种需求本身就不该用分片结构。

## 6. 已知限制与陷阱

- **Key 必须遵守严格契约。** 禁止 NaN/含 NaN 值和接口承载的动态 key；自定义
  `Hash` 必须满足相等值同哈希、稳定、无副作用且并发安全。违反契约的结果可能是
  永久 miss、条目泄漏、data race 或运行时 panic，而不是普通的哈希冲突。
- **零值不可用。** 必须通过 `New` 创建；直接调用零值 map 的方法会 panic。
- **CAS 静默失败。** 没通过 `WithEqualFunc` 提供比较函数时，`CompareAndSwap` 和
  `CompareAndDelete` **恒定返回 false 且不报错**。这是 `V any` 无法自动比较的必然结果，
  但很容易被误读成"CAS 竞争失败"。
- **热点无法拆分。** 分片数固定且不 rehash，若 key 分布不均（例如 `Hash()` 实现得不好），
  热点桶只能靠改 `Hash()` 或重建整张表解决。
- **`Filter` 的分片顺序固定。** `Iterate` 随机选起始桶，是为了让"提前 stop"的限量调用
  不会永远命中同一批分片；`Filter` 没有这么做（固定 0..n-1），
  配合 `stop` 做限量清理时靠后的分片会被反复跳过，需要公平性得自己轮转起点。
- **`ConvertStrKeys` 与入参共享底层数组。** 零拷贝重解释，改一方另一方可见，
  只适合"马上拿去查表"的短期用途。

## 7. 实测数据

以下是引入字符串 xxHash 之前的历史基准；本轮字符串分布、实际实现的性能对照见
[本轮实现与实测](../../../tests/benchmark/algo/IMPLEMENTATION.md)。
历史数字来自本包自带的基准（`go test -bench . -benchmem -benchtime=2s -cpu=8`，
Go 1.26.4 / darwin-arm64 / Apple M5 / GOMAXPROCS=8）。绝对值换台机器就会变，
这里要看的是**相对关系**。

### 7.1 与 sync.Map 的取舍

对比组用 37 个分片、10000 个 key、`RunParallel`：

| 场景 | ConcurrentHashMap | sync.Map |
|------|-------------------|----------|
| 纯读 | 17.7 ns/op，0 allocs | **2.2 ns/op**，0 allocs |
| 纯写 | 39.3 ns/op，**0 allocs** | 31.6 ns/op，63 B/op、2 allocs |
| 8 读 2 写 | 23.5 ns/op，**0 allocs** | 8.6 ns/op，12 B/op |
| GetOrSet / LoadOrStore | 20.6 ns/op，**0 allocs** | 11.3 ns/op，15 B/op、1 alloc |

结论正如 §1 所说：**延迟这一列本包全输**，HashTrieMap 的无锁读不是分片 RWMutex 能比的。
唯一稳定占优的是分配——`sync.Map` 的 `any` 装箱在写路径上每次都要进堆，
本包全程 0 allocs。选它的理由永远是 §1 的那三条（强类型、组合原子操作、分片可见），
不是「更快」。

顺带说明这组数字为什么用 37 个分片：它是历史上随手写的值，低于 §2 建议的
`GOMAXPROCS*8`。按建议调到 256，纯读能从 17.7 降到 8.2 ns/op——仍然是 sync.Map 的 4 倍。
差距是数量级上的，调分片改变不了结论。

### 7.2 分片确实在起作用

以下历史数据是在固定 `GOMAXPROCS=8` 并发度下，只改分片数：

| 分片数 | 纯读 | 纯写 | 8 读 2 写 |
|--------|------|------|-----------|
| 16 | 29.8 ns/op | 55.2 ns/op | 28.6 ns/op |
| 64 | 13.1 ns/op | 34.3 ns/op | 20.2 ns/op |
| 256 | 8.2 ns/op | 21.9 ns/op | 15.3 ns/op |

分片数每翻两番，延迟大约减半，说明固定并发度下竞争被更多分片摊开。
`BenchmarkConcurrentRead/Write/Mixed` 现在用恰好 1/4/16/64 个 goroutine，
可用于独立观察并发度变化；不要把 `RunParallel` 的固定并发结果误标成这些并发度。

`BenchmarkBucketCount` 从另一个角度印证（分片数取 `GOMAXPROCS` 的 1/4/16/64 倍加一）：
9 → 34.9、33 → 23.9、129 → 19.1、513 → 14.1 ns/op。收益递减但没有拐点，
所以 §2 的建议值 `GOMAXPROCS*8` 是「够用且不浪费内存」的位置，不是性能顶点。

### 7.3 O(1) 与热点退化

**元素数量不影响单次操作**：1000 / 10000 / 100000 个元素下混合负载分别是
23.4 / 23.6 / 23.1 ns/op，完全持平。

**热点 key 会退化，但不会崩**：所有 goroutine 争抢 1 个 key 时 41.4 ns/op，
10 个 key 时 29.0，100 个 key 时 25.6。单 key 相当于退回一把全局 RWMutex，
只慢 1.6 倍——因为争用发生在一个 bucket 内部，其余分片不受牵连。

历史 `StrKey`（FNV-1a）写入 34.1 ns/op、0 allocs；当前 xxHash 实现的独立测量见本节开头链接。

### 7.4 不要引用的三个数字

`BenchmarkGetOrSet_Miss`、`BenchmarkDelete`、`BenchmarkHashDistribution/Int64Key*`
都用 `b.N` 个**互不相同**的 key，跑完时表里有几千万个元素。它们量到的是底层 Go map
的扩容与 cache miss（120~145 ns/op），不是这几个操作本身的成本——
`Delete` 真实成本与 `Set` 同量级。想改基准的人注意别跟着这个写法走。

## 参考资料

- [Thomas Wang's Integer Hash Functions](https://gist.github.com/badboy/6267743)
- Java `ConcurrentHashMap` 的分段锁思路
