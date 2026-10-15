# Hive Ketama 优化实施与独立验证

2026 年 10 月 15 日，按全量停服更新实施。生产实现已切换为统一的 64 位带权一致性哈希环，默认每单位权重 512 个虚拟节点。所有服务端和客户端必须一起更新，生产代码不保留旧算法或双环迁移路径。

**1000 节点实测：常驻环堆内存从 47.89 MB 降到 5.20 MB，构建从 254.89 ms 降到 60.83 ms，36 字节 key 查询从 208.0 ns 降到 120.7 ns，查询零堆分配。** 成员和权重不变时，刷新值表约 19.69 μs，无需重建虚拟点。

测试与 benchmark 由独立 subagent 设计、实现并运行。此前的 [优化前报告](README.md)、原始数据和测试内冻结的旧算法保留用于对照；下列数据针对本次实际生产实现，而非前次 compact8/split6 实验原型。

## 已实施的改动

| 范围 | 实现与效果 |
|---|---|
| 算法统一 | 核心 ConsistentHash 包装通用 Ring，两种 picker 与服务端共享同一套协议 |
| 哈希质量与位宽 | FNV32 改为 xxHash64，协议名为 xxhash64-framed-v2 |
| 编码正确性 | 节点名长度和副本序号使用固定小端 64 位编码，区分 vnode 与 query 域 |
| 点位置稳定性 | 副本序号独立于副本总数；增大单节点权重只添加该节点的点 |
| 存储 | hash 与 owner 分离，节点值集中存储；不再为每个点维护 map 和接口值 |
| 索引宽度 | 不超过 65536 节点时每点 10 字节，更大规模自动改用 32 位 owner、每点 12 字节 |
| 构建 | 预分配、复用哈希前缀状态、对临时点排序并确定性去重 |
| 查询 | 默认 hash 不拼接临时字符串，长 key 零堆分配；单节点直接返回 |
| 复用 | Rebind 共享不可变拓扑并创建独立值表，服务端和两种 picker 均已接入 |
| 权重 | provider.NodeWeightI 可选接口；标准 Node 新增可序列化、可 Clone 的 Weight |
| 参数校验 | 非正副本数、显式零权重、未知节点权重及点数/分配大小溢出提前 panic |
| 诊断 | 算法、指纹、名义/实际点数、碰撞、点数组大小、每节点权重/点数/份额 |
| 构建日志 | 每次实际构建拓扑后打印一行 Info 日志，包含算法、指纹、节点/点数、碰撞、存储大小和耗时；Rebind 不打印，不注册专属 metrics |
| 本地迁移边界 | 本地 me 已迁移时，即使 discovery 仍携带它的旧非迁移副本，也从环中排除 |

碰撞仍由字典序最小节点获胜。64 位 hash 不是绝无碰撞，诊断继续公开实际丢点和零份额节点。所有拓扑数组无指针；值对象本身仍由调用方负责并发和快照语义。

## 分布结果与默认副本选择

100 节点精确弧长 CV（标准差/平均份额）如下；这些值不含请求抽样误差：

| 节点名称 | 旧实现 1000 副本 | 新实现 1000 副本 | 新默认 512 副本 |
|---|---:|---:|---:|
| 连续编号 | 7.12% | 3.06% | 4.53% |
| 补零编号 | 6.78% | 3.06% | 4.39% |
| IP:Port | 6.76% | 3.03% | 4.05% |
| 注册路径加编号 | 8.02% | 2.84% | 4.18% |
| 固定种子随机标识 | 5.97% | 3.16% | 4.02% |

新默认 512 在所有这些场景中均比旧默认 1000 更均匀，同时减少近一半的点。新 1000 的偏斜更低，可通过通用构造选项或核心显式参数选用；框架内所有路由方使用统一的 512。默认值是在原有容量偏斜基础上进一步改善，同时降低构建和存储成本的取舍。

75 组分布实验覆盖五种节点名称、10/100/1000 节点及 100/160/256/512/1000 副本，均无丢点。100 万顺序或随机 key 查询的默认 CV 为 4.08%～4.56%。回归测试同时检查相对均值的最大和最小份额，不仅检查所有节点是否收到流量。

旧编码中 node-1 与 node-11 的重叠输入、已知 FNV 前缀碰撞节点对都已转为失败回归测试：新协议必须保留完整点数且节点有有效份额。旧缺陷仍可通过独立 legacy 实验复现，不会把旧算法的行为误当作新算法的期望。

## 内存与 GC 扫描

表中是保留 5 个环、GC 后的堆增量均摊，使用十进制 MB。节点名为 /hive/game/zone-1/node-N。输入节点表先于基线创建，节点对象本体、连接和 picker 缓存不在统计内；这些值不是峰值 RSS。

| 节点数 | 旧实现 1000 副本 | 新实现 1000 副本 | 新默认 512 副本 | 新默认降幅 |
|---|---:|---:|---:|---:|
| 10 | 0.537 MB | 0.103 MB | 0.052 MB | 90.3% |
| 100 | 4.380 MB | 1.016 MB | 0.525 MB | 88.0% |
| 1000 | 47.885 MB | 10.092 MB | 5.202 MB | 89.1% |

1000 节点场景的可扫描堆增量从约 39.43 MB 降到 0.082 MB。该指标表示 GC 的扫描范围，不等同于实测 GC CPU 或停顿降幅。构建使用临时点数组，旧快照也可能仍存活，部署容量应计入这些瞬时内存。

## 性能基准

Apple M2，darwin/arm64，Go 1.27.2，GOMAXPROCS=1，每项 250 ms、重复 3 次取中位数；基准与其他 CPU 密集测试分开运行。旧算法与新生产实现同时编译，避免用不同测试环境下的历史耗时作直接比较。

| 构建场景 | 旧实现 1000 | 新实现 1000 | 新默认 512 |
|---|---:|---:|---:|
| 10 节点 | 1.992 ms | 0.907 ms | 0.431 ms |
| 100 节点 | 19.305 ms | 10.893 ms | 5.326 ms |
| 1000 节点 | 254.885 ms | 123.501 ms | 60.832 ms |

100 节点构建累计分配从 16.664 MB 降为 1.348 MB，新默认构建分配次数为 14。该轮基准采集时包含诊断和框架指标记录，不能与前次不含这些功能的 4 次分配原型直接等同。随后按要求移除了 hashring 专属指标，改为构建后打印一行日志；此处保留原始测量结果，日志格式化和输出成本未包含在这轮数据中。

| 36 字节 key 查询 | 旧实现 1000 | 新实现 1000 | 新默认 512 |
|---|---:|---:|---:|
| 10 节点 | 155.5 ns | 83.8 ns | 78.68 ns |
| 100 节点 | 178.6 ns | 105.1 ns | 99.31 ns |
| 1000 节点 | 208.0 ns | 129.0 ns | 120.7 ns |

所有新实现查询均为 0 B/op、0 allocs/op；旧实现的 36 字节 key 每次分配 64 B。查询使用预生成的 4096 个 key 循环访问，属于热缓存微基准。0、12、36、128、4096 字节 key 的零分配要求另有回归测试。

| Rebind 规模 | 耗时 | 分配量 | 分配次数 |
|---|---:|---:|---:|
| 10 节点 | 0.251 μs | 216 B | 3 |
| 100 节点 | 2.204 μs | 1848 B | 3 |
| 1000 节点 | 19.692 μs | 16440 B | 3 |

100 节点 stateful picker 的完整状态更新基准，包括 map 和连接视图创建，为 15.680 μs、22216 B、219 次分配。它复用点数组，但仍需要独立的连接快照。stateful 对象缓存命中会绕过环，因此查询微基准加速不能直接换算为 RPC 加速。

## 独立验证范围

- 严格成员增删与权重变更：检查两环全部端点并集及其相邻位置，只允许合法归属变化。
- 副本增加：旧点位置和归属保持不变。
- 编码与碰撞：旧失败案例、人工碰撞、字典序赢家、空/NUL/Unicode 身份。
- 协议：前缀状态复用与直接 xxhash.Sum64 对完整输入逐点一致，并固定 golden mapping/指纹。
- 边界：空环、单节点、非法参数、整数溢出、65536/65537 节点的 owner 索引切换。
- 快照：输入 map 独立、诊断输出独立、Rebind 后旧值不变、并发查询与创建新快照。
- 集成：服务端和两种 picker 权重一致、连接状态更新复用拓扑、权重/迁移变化重建拓扑。
- 发现链路：标准 Node 权重 JSON 往返、Clone、缺失和零值归一化。

相关包普通测试与 race 检查通过，go vet 通过。全仓 go test -short 首次执行仅 stream 和 svclife/examples 因沙箱禁止本机 TCP 监听而失败；获得执行权限后这两个包单独重跑通过，其余包首次已通过。依赖外部 etcd/Redis 的部分集成测试根据现有测试逻辑跳过，未声称验证了真实外部服务端到端链路。

## 使用与边界

直接使用通用环时，New 默认等权，WithWeights 指定相对整数容量，WithReplicas 指定每单位权重的点数。框架发现链路使用 provider.NodeWeightI；未实现或返回零按一处理。标准 Node 可在发布前设置 Weight，并通过新节点快照发布变更。权重宜使用小整数比例，不能直接把磁盘字节数等大数当成权重，否则会线性放大点数。

公开构造器对显式零权重 panic，而 provider 层零值表示“未配置，按一处理”，这是可选元数据的归一化规则。已发布的节点值和权重应保持不可变；Rebind 隔离的是值表，不会深拷贝调用方传入的对象。

Zipf 热点实验中，最忙节点仍为均值的 19.93～19.99 倍。业务 key 拆分、限流和热点隔离需要业务语义，本次保持有状态对象的归属和锁协议。默认 xxHash 不提供针对不可信 key 的密码学安全保证；通用环可自定义散列，但不能用未经全参与方协调的函数或密钥改变框架路由。

## 复现命令与结果文件

```bash
GOCACHE=/tmp/hive-ketama-go-build go test -count=1 ./algo/container/hashring ./hashring ./balancer ./standards/picker ./provider ./standards/node
GOCACHE=/tmp/hive-ketama-go-build go test -race -count=1 ./algo/container/hashring ./hashring ./balancer ./standards/picker ./provider ./standards/node
GOCACHE=/tmp/hive-ketama-go-build GOMAXPROCS=1 go test -tags ketama_audit ./hashring -run '^TestAuditV2' -count=1 -v > tests/benchmark/ketama/v2-audit.txt
GOCACHE=/tmp/hive-ketama-go-build GOMAXPROCS=1 go test -tags ketama_audit ./hashring -run '^$' -bench '^BenchmarkV2' -benchmem -benchtime=250ms -count=3 > tests/benchmark/ketama/v2-bench.txt
GOCACHE=/tmp/hive-ketama-go-build GOMAXPROCS=1 go test ./balancer -run '^$' -bench '^BenchmarkKetamaV2PickerStateRebuild' -benchmem -benchtime=250ms -count=3 > tests/benchmark/ketama/v2-picker-bench.txt
GOCACHE=/tmp/hive-ketama-go-build go test -short -timeout=180s ./...
GOCACHE=/tmp/hive-ketama-go-build go vet ./algo/container/hashring ./hashring ./balancer ./standards/picker ./provider ./standards/node ./internal/metrics
python3 tests/benchmark/ketama/summarize_v2.py
```

测试环境需允许监听本机 TCP 端口；完整外部集成测试还需启动 etcd/Redis。

- [94 条审计记录](v2-audit.txt)
- [39 组环基准，每组 3 次](v2-bench.txt)与[完整 picker 基准](v2-picker-bench.txt)
- [结构化结果和中位数](v2-results.json)
- [相关包测试](v2-tests.txt)、[race](v2-race.txt)与[补充 race](v2-extra-race.txt)
- [全仓首次结果](v2-full-short.txt)与[监听权限放行后的两包重跑](v2-loopback-retry.txt)
- [旧算法重放](v2-legacy-replay.txt)
