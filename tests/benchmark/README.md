# 性能基准设计与实测

`tests/benchmark` 回答一个问题：**Hive 自身的开销有多大**，以及它相对 gRPC 固有开销占多少。

本文说明**这套基准怎么设计、测出了什么**。`BenchEnv` 的用法见 `setup_benchmark.go` 的注释（`go doc`）。

---

## 1. 设计

### 1.1 四个测量维度

基准围绕"框架究竟在哪里花时间"来切，而不是笼统地测 QPS：

| 维度 | 想回答的问题 | 关键 benchmark |
|------|-------------|---------------|
| **RPC 路径** | 完整链路延迟里，框架占多少、gRPC 占多少 | `RPCSameObject` / `RPCWithPayload` / `RPCParallel` |
| **对象开销** | 每个对象的常驻成本，能撑多少对象 | `ObjectCount` / `ObjectCreation` / `ObjectDestroy` |
| **纯调度** | 剥掉 gRPC 后，框架自己的派发有多快 | `DispatchOnly` / `DispatchParallel` / `ObjectLookup` |
| **Stream / Tick** | 长连接与周期任务相对 RPC 的收益和代价 | `StreamRoundTrip` / `StreamThroughput` / `TickOverhead` |

**「纯调度」这一组是整套基准的支点**：它绕过 gRPC 直接调 `Dispatcher.Dispatch`，
把框架开销与传输开销分离开。没有它，所有数字都会被 gRPC 的 ~57μs 淹没，
得不出"框架开销只占 1%"这个结论。

### 1.2 Stateless 作默认基线

`BenchEnv` 默认跑 Stateless 模式（`DefaultBenchConfig`）。这是刻意的：
Stateless 与 Stateful 的差别只有"哈希环校验 + 抢锁"，而锁的延迟完全由外部服务决定、
不属于框架开销。用 Stateless 做基线才能测出框架自身的成本。

Stateful 的代价则用一组**可控延迟的 mock 锁**单独测量
（`StatefulBenchConfigWithLockDelay`）：把锁延迟从 0 扫到 5ms，观察它如何传导到对象创建。
这比接一个真 Redis 更有价值——真 Redis 只能给出一个点，而扫描给出的是曲线。

### 1.3 自定义指标

Go benchmark 默认只报 ns/op 和 B/op，不足以描述"每对象成本"。
这套基准通过 `b.ReportMetric` 额外报告：
`bytes/object`、`goroutines/object`、`framework_goroutines`、
`lock_acquires/op`、`lock_ops/req`、`msg/sec`、`connections/object`、`bytes/msg`。

其中 `goroutines/object` 是对"每对象一 goroutine"这条设计承诺的直接验证。

---

## 2. 运行

```bash
make bench                       # 全部，benchtime=2s
BENCH=BenchmarkRPC make bench     # 只跑 RPC 组
BENCHTIME=10s make bench          # 更稳定的结果
HIVE_TEST_WORKER=worker3 make bench   # 改用 standards/worker3（默认是 standards/worker）
```

不经过 gRPC 与 dispatcher、只比较 WorkerManager 实现的基准在 `standards/worker3/bench_test.go`。

⚠️ **`-benchtime` 不要用默认值。** 环境初始化（gRPC 连接、resolver、balancer 就绪）
需要几十毫秒，短 benchtime 会让这部分开销污染结果——
`RPCFirstRequest` 测出的 53ms 就是这部分的量级。推荐 10s 以上。

对比改动前后用 `benchstat`：

```bash
go test -bench=. -benchmem -run='^$' -benchtime=10s -count=5 ./... > new.txt
benchstat old.txt new.txt
```

---

## 3. 实测数据

> 环境：Apple M1。绝对值随机器变化，**关注的是量级与比例关系**，不是具体数字。
> goroutine 计数受 gRPC 内部实现影响，不同版本间会有波动。

### 3.1 摘要

| 指标 | 测量值 | 说明 |
|------|--------|------|
| 稳态 RPC 延迟 | ~57 μs | gRPC 栈开销占主导 |
| 纯调度延迟 | ~600 ns | **仅占 RPC 路径的 ~1%** |
| 每对象内存 | ~11 KB | 主要是 task channel 缓冲 |
| 每对象 goroutine | 1.0 | 符合设计 |
| 并行调度吞吐 | ~6M ops/sec | |
| Stream 单向发送 | ~870 ns | 比 RPC 快 ~65 倍 |
| Stream 往返延迟 | ~35 μs | 比 RPC 快 ~39% |
| Stream 吞吐 | ~742K msg/sec | |
| Tick 空分片开销 | ~15 ns | 零内存分配 |

### 3.2 RPC 路径

| Benchmark | 延迟 | 内存 | 分配次数 |
|-----------|------|------|----------|
| RPCSameObject | **56.7 μs** | 13.2 KB | 227 |
| RPCEmptyPayload | 61.4 μs | 13.2 KB | 227 |
| RPCDifferentObjects | 64.7 μs | 13.4 KB | 235 |
| RPCParallel (100 objects) | 18.3 μs | | |
| RPCConcurrencySingleObject | 19.0 μs | | |

每次请求约 227 次分配，绝大部分来自 gRPC 的序列化，不是框架。
访问不同对象比同一对象多约 8 μs（HashMap 查找 + context 切换）。

**单对象并发与多对象并发延迟接近（19.0 vs 18.3 μs）——串行队列不是瓶颈。**
这是最值得记住的一条：串行执行的设计没有牺牲并发吞吐。

Payload 影响：

| Payload | 延迟 | 吞吐 |
|---------|------|------|
| 0 B | 55.4 μs | - |
| 64 B | 56.6 μs | 1.13 MB/s |
| 1 KB | 59.3 μs | 17.3 MB/s |
| 4 KB | 70.7 μs | 57.9 MB/s |

1KB 以内 payload 对延迟几乎无影响。

### 3.3 对象开销

| 对象数 | 内存/对象 | goroutine/对象 |
|--------|-----------|----------------|
| 100 | 12.3 KB | 1.07 |
| 1000 | 11.1 KB | 1.01 |
| 10000 | 10.8 KB | — |

每对象 ~11 KB 的构成：task channel 缓冲约 8 KB（`QueueSize=1024` × 8 字节指针）、
goroutine 栈 2~4 KB、control channel 与结构体若干。
**内存主要由 `QueueSize` 决定**——对象数量大而消息稀疏的场景，调小它是最直接的优化。

创建 ~72 μs，销毁 ~154 μs（销毁要等 worker goroutine 真正退出）。

### 3.4 纯调度

| Benchmark | 延迟 | 分配 | 吞吐估算 |
|-----------|------|------|----------|
| DispatchOnly | **595 ns** | 176 B / 4 次 | ~1.7M ops/sec |
| TryDispatch | 643 ns | 176 B / 4 次 | ~1.6M ops/sec |
| DispatchParallel | **167 ns** | 64 B / 3 次 | ~6M ops/sec |
| ObjectLookup | **66 ns** | 24 B | |

`ObjectLookup` 的 24 B 分配来自 `WorkerKey()` 的字符串拼接——这是每次派发都会付的成本，
也是目前唯一可见的可优化点。

### 3.5 Stateful 的代价

稳态 RPC：Stateful 与 Stateless 在 mock 无延迟锁下**几乎无差异**（差异落在测量噪声内）。
原因很直接：

| 锁延迟 | 稳态 RPC 延迟 | 每请求锁操作 |
|--------|--------------|-------------|
| 0 μs | 58.8 μs | **0** |
| 1 ms | 64.3 μs | **0** |
| 10 ms | 60.7 μs | **0** |

**稳态 RPC 完全不触发锁操作**——锁只在创建和销毁时用。这验证了 §2 的设计意图。

代价全部落在对象创建上：

| 锁延迟 | 创建延迟 | 锁占比 |
|--------|----------|--------|
| 0 μs | 86 μs | 0% |
| 100 μs | 241 μs | 41% |
| 1 ms | 1.59 ms | 63% |
| 5 ms | 6.25 ms | 79% |

**结论：Stateful 的性能等于锁服务的性能。** 1ms 的锁延迟就让创建慢 18 倍。
选型时锁服务的 P99 延迟应控制在 1ms 以内。

Stateful 比 Stateless 多 2 个框架 goroutine（哈希环的 watch 与合并）。

### 3.6 Stream

| 场景 | 延迟 | 对比 RPC |
|------|------|----------|
| Connect（对象已存在） | 8.8 μs | |
| Connect（需创建对象） | 16.5 μs | |
| Send（空消息） | **871 ns** | **快 65 倍** |
| Send（并行） | 802 ns | |
| RoundTrip | **34.8 μs** | 快 39% |
| Throughput（单向） | 1.66 μs/msg | ~742K msg/sec |

发送吞吐随 payload 增大而提升，4KB 时达 ~1.36 GB/s。

每连接内存：同一对象上多连接时约 3.6~6.4 KB；大规模独立连接场景约 40~50 KB/连接
（含 gRPC 自身的收发 buffer）。**后者才是容量规划该用的数字。**

**选型结论**：单向高频消息用 Stream（65 倍差距）；一问一答的低频调用用 RPC 更简单。

### 3.7 Tick

| Benchmark | 延迟 | 分配 |
|-----------|------|------|
| TickOverhead（空分片） | **15.5 ns** | 0 B |
| TickSingleObject（走完全部分片） | 706 ns | 0 B |
| TickShardIteration（1000 对象） | 30.9 μs | |

| 对象数 | 一轮总耗时 | 平均每对象 |
|--------|-----------|-----------|
| 100 | 15.7 μs | 157 ns |
| 1000 | 113 μs | 113 ns |
| 10000 | 4.4 ms | 440 ns |

**Tick 全程零内存分配**，不制造 GC 压力——这对"每秒唤醒上万个对象"的场景是硬要求。
有活跃 stream 时 Tick 性能无明显变化；Tick 与 RPC 并发时总延迟接近纯 RPC，
说明二者串行执行没有引入额外竞争。

---

## 4. 与设计预期的对照

| 设计承诺 | 实测 | 结论 |
|----------|------|------|
| 每对象 1 个 goroutine | 1.0~1.07 | ✓ |
| 每对象内存 8~12 KB | 10.8~12.3 KB | ✓ |
| 框架开销远小于 gRPC | 600 ns vs 57 μs（~1%） | ✓ |
| 串行执行不损吞吐 | 单对象并发 ≈ 多对象并发 | ✓ |
| 锁仅用于创建/销毁 | 稳态 RPC 锁操作数 = 0 | ✓ |
| Stream 优于 RPC（高频） | 单向快 65 倍 | ✓ |
| Tick 开销可忽略 | 15 ns / 零分配 | ✓ |

---

## 5. 相关文档

- 根 [README.md](../../README.md) §7：资源开销概览
- [integration/README.md](../integration/README.md)：正确性的端到端验证
- [standards/worker/README.md](../../standards/worker/README.md)：`QueueSize` 等参数如何影响上面这些数字
