# panicwrap 设计

`panicwrap` 把一次函数调用里的 panic 就地转成 error：记下 panic 值和完整堆栈，
返回给调用方，不再向上抛。

本文说明**为什么这么设计**，API 语义见代码注释（`go doc`）。

---

## 1. 定位：信任边界上的安全网

Go 的默认行为是 panic 逐层展开直到进程退出。这对单机工具是合理的，
对承载大量对象的长驻服务不是：一个业务回调里的空指针不该带走同进程的其他几万个对象。

因此本包的用武之地非常具体 —— **框架调用用户代码的那一行**。仓库里的全部调用点都符合这个描述：

| 调用点 | 被保护的是 |
|--------|------------|
| `dispatcher/managed_object.go`、`object_manager.go` | 用户实现的 `Init` / `Destroy` / `Tick` |
| `middleware/server/delegate.go` | 用户的 RPC handler |
| `stream/server.go`、`standards/streammgr`、`standards/hostmgr` | 用户的 stream 回调 |
| `resolver/resolver.go` | 用户的服务发现回调 |

反过来，**框架内部逻辑不该用它**：那里的 panic 是自己的 bug，掩盖只会让问题更晚暴露。
业务代码内部也不该用它做流程控制，可预期的失败必须走 error 返回值。

## 2. 为什么每个 arity 各写一份

`Do` / `Do1` / `Do2` / `Do3` / `DoE` / `Do1E` 是同一段逻辑抄了六遍。这不是没想过收敛，
而是三条路都堵死了：

```
    goal: one wrapper for func(A, B, ...) [error]
      |
      +-- generics with variadic type params ...T any  -> Go has no such feature
      +-- fn func(...any) + boxing               -> loses compile-time type check
      +-- reflect.Call                           -> loses type check AND costs ~100x
      |
      v
    enumerate arities, stop where the tail gets thin
```

停在 3 是经验取舍：框架回调绝大多数是 0~3 个参数（`ctx` + 1~2 个业务参数），
再往上写闭包更清楚。表里缺的组合（比如 3 参数且返回 error）本来就该写闭包。

**这些变体买的是调用点的可读性，不是性能。** 容易被想当然地认为"传函数加参数比构造闭包省一次分配"，
实测并非如此：`Do(func(){ f(x, y) })` 与 `Do2(f, x, y)` 在本包场景下都是 0 分配、
耗时同一量级（闭包不逃逸，编译器就地栈分配）。误以为它是性能优化而到处套用，
只会换来更长的调用点和 recover 带来的内联阻断。

## 3. 语义统一：捕获、记录、不重抛

六个包装器的行为完全一致 —— recover 拿到 panic 值，用 `logger.Error` 记下值和堆栈，
返回 `fmt.Errorf("panic: %v", r)`。三个刻意的选择：

**不重新抛出。** 安全网的意义就是拦住。若还要向上抛，调用方仍需自己写 recover，
包装器只剩记日志的价值。

**日志写在包内，而不是交给调用方。** 堆栈只在 recover 现场可得：defer 执行时
panic 路径上的帧尚未弹出，此刻抓到的栈包含真正的 panic 位置（已实测确认）；
一旦包装器返回，这些帧全部消失，调用方拿着 error 再打日志只能得到自己的调用栈。
现场记录是唯一能保住定位信息的时机。这条约束也解释了为什么本包要依赖 `hive/logger` ——
详见 §5。

**error 不携带原始 panic 值。** 调用方几乎不可能对 panic 做分类处理，
真正需要细节的是排查问题的人，而人看的是日志和堆栈。error 只承担"这次调用失败了"
这一个信息，保持简单。

## 4. Retry：重试与保护绑在一起

`Retry` 是 `DoE` 的循环版：每次尝试都独立包一层，因此**panic 被当作一次普通失败**，
而不是终止重试。这对"下游偶发抽风"的场景是对的 —— 第一次调用 panic 不代表第二次也会。

两个必须知道的行为：最后一次失败后不再等待 `delay` 直接返回；
`attempts <= 0` 时 `fn` 一次都不执行、直接返回 `nil`，看起来像成功。
第二条是真陷阱，次数来自配置或计算时务必先校验。

等待用的是 `time.Sleep`，不感知 context，也无法取消。需要可中断的重试请自行实现 ——
本包不引入 ctx 参数，是为了让六个包装器保持同一个极简签名族。

## 5. 已知代价

**依赖 `hive/logger`。** 这是 `algo/` 里唯一一个依赖框架自身包的子包，
与"零外部依赖优先"的入库原则相冲突。接受它是因为 §3 的论证：日志必须在 recover 现场打，
而让每个调用点注入一个 logger 会把这个包最大的优点（调用点只有一行）彻底葬送。
代价记在这里：把 `panicwrap` 拿出 hive 复用时，需要一并处理这条依赖。

**recover 阻断内联。** 单次包装的开销在纳秒级，但带 defer+recover 的函数无法被内联，
对极热的内层循环有可见影响。正确做法是把保护上提到循环之外，而不是包住循环体。

**捕获范围只到当前 goroutine。** 被包装函数内部 `go func(){...}()` 起的 goroutine
panic 抓不到，必须在那个 goroutine 里再包一层；`runtime.Goexit` 同样不在覆盖范围内。

**状态不回滚。** panic 被吞掉后，被包装函数留下的半成品状态（改了一半的结构、
没释放的锁）原样保留，调用方必须自己决定这次失败意味着什么。仓库里三种处置各不相同：
`InitObject` panic 视同初始化失败，回滚分布式锁、对象不创建；
`Destroy` panic 被忽略、销毁流程照常走完；RPC handler panic 只让本次请求返回
`ErrServerPanic`，对象继续存活。**没有一种通用答案**，这也是本包只返回 error、
不替调用方做任何决定的原因。
