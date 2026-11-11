# 集成测试设计

`tests/integration` 是 Hive 的端到端测试套件：**不使用任何 mock**，对着真实的 etcd、
真实的 Redis 和真实的 gRPC 服务端跑完整链路。

本文说明**这套测试怎么组织、为什么这么组织**。具体断言看测试代码本身。

---

## 1. 为什么不用 mock

各包的单元测试里已经有 mock discovery / mock lock / mock worker，覆盖分支逻辑足够了。
但 Hive 的核心保证——对象唯一性、平滑迁移、两段式停止——本质上是**时序问题**：

- 唯一性取决于 CAS 抢锁与哈希环更新之间的真实竞争；
- 迁移取决于 etcd watch 的推送延迟与 `CheckAndKickObjects` 的实际耗时；
- 两段式停止取决于 gRPC buffer 里真的还有没有未处理的消息。

Mock 会把这些时序抹平，测出来的"通过"没有说服力。所以这一层坚持用真依赖，
代价是需要本地起 etcd 和 Redis，且整套跑完约 3 分钟。

依赖不可用时测试**跳过而不是失败**（`t.Skipf`），这样在没装依赖的机器上
`go test ./...` 仍然可用。

---

## 2. 测试环境的结构

```
┌──────────────────────────────────────────────────────────────────┐
│                            TestEnv                               │
│                                                                  │
│   etcd (127.0.0.1:2379)          Redis (127.0.0.1:6379)          │
│   node registry + discovery      distributed lock                │
│          │                              │                        │
│          ▼                              ▼                        │
│   ┌────────────────────────────────────────────────────┐         │
│   │  TestServer[0..N]   (real gRPC server per node)    │         │
│   │    Dispatcher (stateful) + worker.Manager          │         │
│   │    + ObjectDispatcherUnaryInterceptor              │         │
│   │    + stream.BindStreamServer                       │         │
│   └────────────────────────────────────────────────────┘         │
│          ▲                                                       │
│          │  hive:/// + StatefulKetama + retry interceptor        │
│   ┌────────────────────────────────────────────────────┐         │
│   │  single ClientConn shared by all test cases        │         │
│   └────────────────────────────────────────────────────┘         │
└──────────────────────────────────────────────────────────────────┘
```

`TestEnv` 起 N 个**进程内但相互独立**的节点：各自有自己的 `node.Node`、
自己的 Dispatcher、自己的 gRPC listener，通过 etcd 相互发现。客户端只有一个
`ClientConn`，走完整的 resolver + balancer + 拦截器链——也就是说，
路由是**真的**由一致性哈希算出来的，不是测试代码指定的。

`AddServer` / `RemoveServer` 用一个全局递增的 `nextServerIdx` 生成节点 key，
避免"删掉再加"时复用 key 撞上 etcd 里尚未过期的旧注册。

**测试间的隔离**靠两件事：etcd 用独立的 watch prefix，Redis 在 `Setup` 时清掉
`hive-test-lock:*` 下的残留锁（上一轮崩溃可能留下小时级 TTL 的锁，不清会毒化后续测试）。

---

## 3. 两个放大时序的手法

真依赖带来真时序，但真时序往往太快，竞态窗口小到测不出来。套件用两个手法把窗口撑开：

**注入延迟**：`InitObject` 和 `Destroy` 各自 sleep 500ms（`ObjectInitDelay` /
`ObjectDestroyDelay`）。这让"对象正在创建时又来一个请求"、"销毁尚未完成时节点已从环上消失"
这类窗口稳定可测。

**用 objectKey 前缀触发 panic**：`panic-init-` / `panic-destroy-` / `panic-tick-` /
`panic-onconnect-` 四个前缀分别让对象在对应生命周期回调里 panic。
比起给 `TestObject` 加配置开关，前缀的好处是**不需要在测试和对象之间传递状态**——
客户端只要用这个 key 发请求，服务端就会在指定阶段炸。`panicInitUntil` 再补一个时间维度，
用于"先失败几次、之后恢复"的重试场景。

---

## 4. 覆盖范围

| 文件 | 覆盖 |
|------|------|
| `lifecycle_test.go` | 对象创建/销毁/重建、Kick、Kill、Exist、按数量与按空闲时间淘汰、Tick 调度、销毁顺序、带 stream 的销毁 |
| `migration_test.go` | 加节点、减节点、节点重启后的对象迁移与重新路由 |
| `close_test.go` | 优雅停机：所有对象走完 Destroy、锁被释放；CloseReason 正确 |
| `panic_test.go` | Init / Destroy / Tick / OnConnect / StreamHandler / RPC handler 六处 panic 的恢复；panic 后经 streammgr 重连 |
| `hostmgr_test.go` | Host 级 stream 的收发与目标节点重启后的重连 |
| `worker3_test.go` | 只有 `standards/worker3` 才有的行为：RPC / Tick 主动关闭后在新实例上继续、Init 退避、Kill 卡在回调里的对象后立即恢复。以 `standards/worker` 运行时跳过 |
| `setup_test.go` | 环境搭建 + `TestObject` / `TestStreamHandler` 的实现 |

`TestStreamHaltingOnDestroy` 是这套测试里最重要的一个：它是两段式停止唯一的端到端验证。

---

## 5. 运行

```bash
# 前置：本地起 etcd 与 Redis
p=tests/integration make test
```

- **必须带 `-race`**（`make test` 已带）。这套测试的价值有一半在竞态检测上。
- **同一套用例对两种 WorkerManager 都要通过**：默认用 `standards/worker`，设置 `HIVE_TEST_WORKER=worker3` 改用 `standards/worker3`。
  套件验证的是框架对外的契约，而不是某个实现的细节，所以换实现不换用例；改动 dispatcher / middleware / worker 时两种都跑。
- 全套约 3 分钟，主要花在注入的 Init/Destroy 延迟和迁移等待上。
- `go test ./...` 会让本套件与其它包**并行**竞争同一个 etcd / Redis。
  排查偶发失败时，先单独跑本目录再下结论。

---

## 6. 相关文档

- 根 [README.md](../../README.md) §4：这套测试要验证的对外契约
- [dispatcher/README.md](../../dispatcher/README.md)：唯一性协商与两段式销毁的设计
- [benchmark/README.md](../benchmark/README.md)：性能基准与实测数据
