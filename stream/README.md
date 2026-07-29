# stream 设计

`stream` 是 Hive 的双向长连接层：把一条 gRPC 双向流两端的 `(ctx, api, data)` 与
`proto.Message` 互相转换，并把入站消息派发给上层的 `StreamConnector`。它**不持有任何业务状态**。

本文说明**为什么这么设计**。各 API 的具体语义、参数与调用约束见代码注释（`go doc`）。

---

## 1. 边界：薄封装

stream 只依赖 `core` 的四个接口（`ClientStream` / `ServerStream` / `StreamHandler` /
`StreamConnector`）、`context` 与生成的 `proto`，**不依赖 dispatcher**。它做且只做三件事：

1. 编解码：TraceId、gRPC metadata、per-message deadline 与 `proto.Message` 之间的转换；
2. 路由选择：按 ctx 里有无 ObjectKey 决定交给哪个 connector；
3. 生命周期骨架：接收循环、连接确认、Disconnect 触发。

对象归属、串行执行、halting 判定、锁——全部在上层。这条边界的直接收益是：stream 层**没有状态机**，
只有一个三态的 `confirmState`（见 §2），其余状态都在 `ManagedObject` 里，
见 [dispatcher/README.md](../dispatcher/README.md)。

消息 payload 以 `[]byte` 原样穿过，框架不再包一层序列化，也不引入自己的消息队列——
消息的排队完全落在 gRPC 自身的流控 buffer 上。需要发送队列的场景由
[standards/streammgr](../standards/streammgr/README.md) 提供。

---

## 2. 连接确认：为什么是应用层消息

gRPC 双向流的建立是**传输层**行为。`Stream()` 一被调用，客户端的 `c.sc.Stream(ctx)` 就已经返回了，
但此时服务端的 `Connect` 回调（鉴权、加载状态、Occupy 抢锁）可能还没跑、也可能失败。

自然的想法是让客户端等 `grpcStream.Header()`。**这条路是错的**：gRPC-Go 的 `Header()` 在服务端
直接以错误结束调用、从未发送 header 时会返回 `(nil, nil)`——错误被吞掉，客户端会把一次失败的连接
判定成功，随后的 `Send` 全部石沉大海。

框架因此改用应用层的 `CONNECTED` 消息（`MessageKind_CONNECTED`）：

```
Client                                   Server
  │  Stream(ctx)                           │
  │──────────────────────────────────────▶ │  connector.Connect(ss)
  │                                        │        │
  │  blocked in RecvMsg                    │        ├─ ok
  │                                        │        │  ConfirmConnected(md)
  │  ◀──────────── CONNECTED ───────────── │        │  (framework auto-sends
  │  Connect() -> ClientStream             │        │   one if user did not)
  │                                        │        │
  │                                        │        └─ err: Stream() returns
  │  ◀──────────── RPC status(err) ─────── │
  │  Connect() -> err
```

失败路径靠的是 gRPC 的天然性质：`Connect` 返回 error 时 `Server.Stream` 直接 return，
客户端阻塞中的 `RecvMsg` **一定**会收到这个错误。成功与失败因此都有确定的信号。

**confirmState 的三态**（`server.go`）承担了"谁来发、发几次"的裁决：

| 状态 | 含义 | 迁出方式 |
|------|------|----------|
| `confirmStateConnecting` | 初始，`Connect` 回调执行中 | CAS 到 Done 或 Closed |
| `confirmStateDone` | 已发出 CONNECTED（用户调用或框架自动） | 终态；再次调用报错 |
| `confirmStateClosed` | `Connect` 返回了 error | 终态；拒绝晚到的确认 |

三态而非布尔，是为了区分"已经确认过"和"这条连接已经废了"两种拒绝理由，
也堵住一类竞态：用户在 `Connect` 里起了 goroutine，`Connect` 已经报错返回，
那个 goroutine 才慢悠悠地调 `ConfirmConnected`——CAS 到 Closed 让它安全失败。

**框架自动确认**：`Connect` 正常返回而用户没调 `ConfirmConnected` 时，框架用空 metadata 补一次。
这让"不关心握手 metadata"的常见场景零成本，同时保持客户端的等待条件永远能被满足。
代价是 `Send` 必须排在 `ConfirmConnected` 之后——客户端在收到 CONNECTED 前会**丢弃**所有消息，
这是 `Connect` 里握手循环的直接结果。

---

## 3. 两段式停止在 stream 层的分工

两段式停止的**决策**在 `ManagedObject.BeginDestroy`，stream 层只提供三个原语：

```
ManagedObject          serverStream           clientStream
     │                      │                      │
  halting=true              │                      │
     │   ss.Halting()       │                      │
     │─────────────────────▶│──── HALTING ────────▶│  halting=true
     │                      │                      │  CloseSend()
     │                      │◀─── EOF ─────────────│
     │                      │  recv loop exits     │
     │◀── RecvDone closed ──│  close(recvDone)     │
     │                      │  cf() -> ctx.Done()  │
     │                      │  handler.Disconnect  │
```

- `Halting()` 发一条 `MessageKind_HALTING`，**不改变服务端任何状态**——服务端仍能收、仍能发。
- 客户端在 `recv()` 内部消化 HALTING：置 `halting=true`（后续 `Send` 返回 `core.ErrHalting`）、
  调 `CloseSend()`，然后**继续循环收剩下的消息**。HALTING 因此对调用方完全透明，
  `Recv()` 只会返回 NORMAL 消息或最终的错误。
- `recvDone` 是"不会再有新消息进队"的信号。它在接收 goroutine 退出时 close，
  上层等的是它而不是 `Disconnect` 回调——`Disconnect` 是用户代码，可能被业务逻辑无限拖住。

超时兜底在上层：`standards/worker` 的 `BeginDestroyTimeout`（默认 3s）到期就强制进入 Destroy。

---

## 4. 锁的粒度：Send 加锁，Recv 绝不加锁

gRPC 的 `SendMsg` 不允许并发调用，而 `ss.Send()` 可能被对象的 worker 在任意时刻调用，
所以 `Send` / `Halting` / `sendConnected` 共用一把 `mu`。

`Recv` **不能**用同一把锁，甚至不能用锁：`RecvMsg` 是阻塞调用，空闲连接上它会一直挂着。
一旦它持锁，服务端就再也发不出任何消息——包括 HALTING，两段式停止直接死锁。

不加锁的安全性来自约束而非同步原语：`serverStream.Recv()` 只在框架自己起的那一个接收 goroutine 里调用，
天然串行。客户端侧同理，`Recv()` 由调用方串行驱动。

复用的消息结构体沿用同一套边界：`sm`（发送）由 `mu` 保护，`rm`（接收）由单 goroutine 独占。
复用是为了免掉每条消息一次 `proto.Message` 分配；配套的 `resetPayload` 在每次收发后清掉
`Data` / `Meta` / `TraceId` 三个引用字段，避免复用的结构体长期钉住一个大 payload 不放。

---

## 5. Object 流与 Host 流

同一个 gRPC 方法承载两类连接，靠 ctx 里有没有 ObjectKey 区分：

| ctx | connector | 用途 |
|-----|-----------|------|
| 有 ObjectKey | `objectConnector`（通常是 Dispatcher） | 路由到具体对象，消息在该对象 worker 中串行处理 |
| 无 ObjectKey | `hostConnector` | 节点级连接，用于广播、管理通道 |

用一个方法而不是两个，是因为两者的收发骨架、握手、两段式停止完全一致，差别只在派发目标。

选中的 connector 为 nil 时返回 `core.ErrStreamUnimplemented`（`Unimplemented`）而不是静默降级：
只绑了 object 流的服务收到 host 流连接请求，应该是一个明确的错误。

---

## 6. per-message deadline 只走 client → server

`Message.deadline_unix` 只由 `clientStream.Send` 写入、只由 `serverStream.Recv` 还原到 ctx，
反方向不带。这不是没做完，而是两个方向的排队模型不同：

- **client → server**：消息可能在 `standards/streammgr` 的发送队列里等待重连
  （`sendQ` + `pending` 跨重连保留），一条排了很久的消息投出去往往已经没有意义，
  所以需要一个随消息走的过期时间，让发送侧丢弃、也让服务端业务能判断是否值得处理。
- **server → client**：`ss.Send()` 直接写在一条活着的 stream 上，没有中间队列，
  消息不会"变旧"；连接断了就是断了，`Send` 直接报错。

deadline 用 unix 秒的绝对时间戳而不是 duration，是因为它要跨进程传递——相对时间在传输后无法还原起点。

---

## 7. 资源模型

**服务端每条连接 1 个 goroutine**，只做一件事：循环 `Recv` 并调 `handler.Handle`。
它的存在是为了把阻塞的 `Recv()` 与其它三件事解耦：本地 `Close()`、两段式停止、`Disconnect`。
`Server.Stream` 主体则停在 `<-ctx.Done()` 上，因此：

- `Close()` 只需 `cf()`，不必等待任何 I/O；
- 接收循环退出时 `defer cf()`，两条路径汇合到同一个 `ctx.Done()`；
- `Disconnect` 保证在接收循环结束**之后**执行，语义上即"所有入站消息都已交给 Handle"。

**客户端 0 个 goroutine**：`clientStream` 不起后台循环，`Recv()` 由调用方驱动。
需要托管接收的场景交给 `standards/streammgr` / `standards/hostmgr`。

`handler.Handle` 用 `panicwrap.Do3` 包住：单条消息处理 panic 只丢这一条消息，
接收循环继续、连接不断。这与"一条 stream 承载一个对象的全部消息"的模型相配——
为一次业务 panic 拆掉整条连接，代价远大于收益。

---

## 8. 相关文档

- [dispatcher/README.md](../dispatcher/README.md)：谁在调用 `Halting()`、为什么等 `RecvDone`
- [standards/streammgr/README.md](../standards/streammgr/README.md)：Object 级连接托管与 TTL 丢弃
- [standards/hostmgr/README.md](../standards/hostmgr/README.md)：Host 级连接托管与广播
- 根 [README.md](../README.md) §4.4：Stream 可靠性的对外保证与不保证
