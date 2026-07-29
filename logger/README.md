# logger 设计

`logger` 是 Hive 的结构化日志层：把 zap 的 encoder / core / syncer 组装过程收敛成一条 fluent 配置链，
再用「全局」和「context」两个入口固定「从哪儿取 logger」这一步。它不定义自己的级别类型与字段构造器。

本文说明**为什么这么设计**，API 语义见代码注释（`go doc`）。

---

## 1. 分层

```
   option layer            builder layer              impl layer
+----------------+      +------------------+      +------------------+
|     Config     |      |     Builder      |      |   loggerImpl     |
|  OutputConfig  | ---> |  fluent methods  | ---> |   (Logger impl)  |
|  FileConfig    |      |  Build()         |      |                  |
|  ConsoleConfig |      +------------------+      +------------------+
+----------------+               |                          |
                                 v                          v
                          zapcore.Core(s)            *zap.Logger
                                                  + []closableSyncer
```

- **option**（`config.go`）：纯数据、无行为。可以由配置文件反序列化得到，交给 `NewBuilderFromConfig`。
- **builder**（`builder.go`）：把配置翻译成 zap 构件——每个 `OutputConfig` 变成一个 `zapcore.Core`
  （多个则 `NewTee` 合并），并收集需要生命周期管理的 syncer。
- **impl**（`logger.go`）：`loggerImpl` 持有 zap logger、级别开关与受管输出。

在这之上还有两个入口，它们不是新的层，只是把「从哪儿取 logger」固定下来：`global.go` 从包级变量取，
`context.go` 从 `ctx` 取、取不到回落到包级变量。

级别（`zapcore.Level`、`zapcore.ParseLevel`）、字段构造器（`zap.String()` 系列）、动态级别开关
（`zap.AtomicLevel`）一律直接用 zap 的类型：同义 API 只制造选择困难，还会在 zap 升级时产生翻译成本。

### 1.1 不做什么

| 不做 | 理由 |
|------|------|
| Context 字段提取（trace_id / user_id…） | 属于业务追踪基础设施，日志库不该硬编码业务字段。需要时在业务层 `With()` 预置，再放进 ctx |
| Stats / HealthCheck / ErrorHandler | 写入统计与健康检查属于可观测性侧，用 Prometheus 采集比库内自建合适 |
| 自己的 Level / AtomicLevel / ParseLevel | zap 已经有了 |
| `Printf` 风格接口 | 与结构化日志的目标冲突：`msg` 必须是稳定文本，同一类日志才能按 msg 聚合 |

### 1.2 不可变，且预置字段下沉给 zap

`With()` 返回新的 `loggerImpl`，共享输出列表、级别开关与关闭状态，因此派生 logger 可以自由分发而不
互相污染；任意派生实例调用 `Close()` 都能正确关闭整组输出，且只关一次。

预置字段**不**由本包自己保存，而是直接交给 `zap.Logger.With()`：zap 会把它们一次性预编码进 encoder
缓冲，之后每条日志只拷贝这段已编码前缀。自己存一份 `[]zap.Field` 再在每次打日志时合并，等于每条日志
多一次 slice 分配加一次重复编码——而且这次分配发生在 zap 判级别**之前**，级别关着也照付。
代价是 `With()` 本身更贵（要克隆 encoder 缓冲），盈亏平衡点约在派生 logger 打第 3 条日志，
只 `With` 不打日志的场景才吃亏，那种场景本就该用 zap 的 `WithLazy`。

---

## 2. 全局 logger 为什么没有锁

`globalLogger` 是一个普通包级变量，**没有锁，也没有原子操作**，这是刻意选择：读路径（`Info` 等）
是包级函数的第一条语句、出现在所有热点上，用 `atomic.Value` 会多一次 load 与接口拆箱，
`sync.RWMutex` 更贵；而写路径（`SetGlobalLogger`）在真实用法里只发生一次——`main` 启动阶段。

代价写在契约里：**启动之后再替换全局 logger 是数据竞争**。而 `SetGlobalLogger(nil)` 被忽略
而不是照单接受——装进 nil Logger 会让之后每次打日志都 panic，这类误用通常藏在配置分支里，
静默保留旧 logger 比崩溃安全。

---

## 3. 默认 logger：为什么按级别分流两路 console

包加载时即有可用 logger，不需要初始化。它是 JSON 编码、`InfoLevel`、带 caller、`Error` 起附加
stacktrace，并且分两路 console：

```
              +-- [Debug, Warn] --> stdout
default log --+
              +-- [Error, Fatal] -> stderr
```

容器与进程管理器（Docker、K8s、systemd）天然按 stdout/stderr 分流，让错误日志走 stderr
就能不解析内容把告警流分出来。实现上直接复用 `OutputLevelRange`，没有特殊路径。构建失败时
回落到 noop 而不是 panic：这段代码在包初始化期执行，panic 会让整个进程起不来（该分支实际不可达）。

---

## 4. Context logger

key 用包内私有的空结构体 `ctxLogger{}`：零内存开销，且 Go 的类型是名义等价的——即便别的包也定义
同名 `type ctxLogger struct{}`，两者也不相等，不会互相读到对方的值。

```
CtxInfo(ctx, ...) -> CtxLogger(ctx) -> ctx.Value(ctxLogger{})
                                          |-- found      -> that logger
                                          `-- not found  -> globalLogger
     (nil ctx / nil stored logger also fall back to globalLogger)
```

**为什么降级而不是返回 nil 或报错**：`CtxXxx` 的价值就在于调用点不必关心 ctx 里到底有没有 logger。
如果需要判空，每个调用点都要写分支，这个 API 就没有意义了。降级保证日志不会因为忘了 `SetCtxLogger`
而丢失——代价是「请求级字段静默消失」，这是明知的 trade-off。

**与 `With()` 的分工**：`With()` 决定「这个 logger 带什么字段」，`SetCtxLogger` 决定
「这条链路用哪个 logger」。两者组合足以覆盖请求级日志的绝大多数需求，不需要 extractor 机制。

---

## 5. 输出与生命周期

```
                       +--> consoleSyncer (stdout/stderr)  [unbuffered, unmanaged]
zapcore.Tee(cores) ----+
                       +--> bufferedFileSyncer             [managed: Rotate/Close]
                              |
                              +-- zapcore.BufferedWriteSyncer  (periodic flush)
                              +-- fileOutput -> lumberjack     (rotate/clean/compress by size)
```

**file 与 console 的缓冲策略相反**：file 先进 `BufferedWriteSyncer`，按 `FlushInterval`（默认 1s）
批量落盘，显著降低锁竞争与磁盘 I/O；console 用 `zapcore.Lock` 包住 `os.Stdout` / `os.Stderr`
保证多 goroutine 写入不交错，但**不加缓冲**——console 主要用于调试，实时性优先于吞吐。

三个生命周期方法的语义边界：

| 方法 | 语义 | 幂等？ |
|------|------|------|
| `Sync` | flush 缓冲，logger 仍可用 | 是 |
| `Rotate` | 先 Sync，再让每个受管输出切一次文件；console-only 时为 no-op | **否**，每次调用都真的切一次 |
| `Close` | flush + 释放资源（停 flush goroutine、按需 RotateOnClose、关文件句柄） | 是 |

`Close` 的幂等靠 Builder 构造时分配、在所有 `With` 派生实例间共享的 `atomic.Bool` + CAS 保证——
`RotateOnClose` 与关闭文件句柄本身都不幂等，重复 `Close()` 会多切一次日志。`Rotate` 不做幂等，
是因为「手动切一刀」本来就是显式动作，去重反而违背意图。

`Rotate`/`Close` 都**遍历完所有输出才返回**，不因其中一个失败而中断——否则排在后面的文件句柄和
flush goroutine 会漏掉。多个错误用 `errors.Join` 合并，调用方仍可用 `errors.Is` 逐个判定。

`consoleSyncer.Sync()` 有意实现为 no-op：console 没有需要 flush 的东西，而 `os.Stdout.Sync()`
在终端/管道上会返回 `EINVAL`/`ENOTTY`，透传出去会让 `defer log.Close()` 无端报错。多输出场景下
若第 N 个输出构建失败，前 N-1 个已持有文件句柄与 flush goroutine，`Build()` 返回错误前会逐个关掉。

---

## 6. Fatal 的三种行为语义

zap 默认在 `core.Fatal` 内部直接 `os.Exit`，这会让带缓冲的 file 输出**丢失 Fatal 日志本身**——
最需要看到的那一条。本包给底层 zap logger 装 `continueAfterFatal` 钩子，让 zap 写完 Fatal 条目后
**继续返回**，再由 `loggerImpl.Fatal` 接手：

```
loggerImpl.Fatal
   |
   +-- core.Fatal(...)   // write; continueAfterFatal makes it return
   +-- Sync()            // flush first, always
   +-- switch FatalBehavior:
         FatalExit  -> os.Exit(1)   // default, production
         FatalPanic -> panic(msg)   // testable: recover in tests
         FatalLog   -> return       // record only, caller keeps running
```

**契约是「先 flush，再决定去留」**，三种行为只在最后一步分叉。`FatalPanic` 让「走到 Fatal」
在测试里可断言而不杀掉测试进程；`FatalLog` 用于 Fatal 只作为最高告警级别的场景。
`Fatal` 本身只应出现在 `main` 或初始化路径——库代码返回 error，由上层决定是否致命。

> 不能用内置的 `zapcore.WriteThenNoop`：它是零值，zap 的 `terminalHookOverride` 会把零值当成
> 「未设置」而回退到 `WriteThenFatal`（直接退出），无法表达「写入后继续」。

---

## 7. 级别控制：为什么暴露 zap.AtomicLevel 而不是自造

`Build()` 创建一个 `zap.AtomicLevel` 并交给全部 core，因此调级是 lock-free 的，且立即对所有
goroutine 生效。不自造一层的理由不止「zap 已经有了」：`zap.AtomicLevel` 同时实现了
`zapcore.LevelEnabler` 与 `http.Handler`（GET 读级别、PUT 改级别），暴露原类型就直接得到了
线上动态调级端点；包一层就要么丢掉这个能力，要么把它再翻译一遍。

`OutputLevelRange` 不是替换级别判定，而是**与全局 level 组合**（`global.Enabled(l) && min <= l <= max`），
这样分级分流的输出仍然受调级影响——线上临时开 Debug 时不必逐个输出去调。需要完全脱离全局 level
的高级场景，用 `OutputConfig.LevelEnabler` 直接替换。

调级能力通过可选接口 `LevelController` 取得，而不放进 `Logger` 接口：noop logger 与
`WrapZapLogger` 的产物上「调整级别」没有确切语义，放进主接口只会逼它们提供假实现。

---

## 8. CallerSkip 为什么默认是 2

zap 记录 caller 需要跳过固定层数的调用栈。默认值 `2` 对应包级入口：

```
user code -> logger.Info (global.go) -> loggerImpl.Info -> zap.Logger.Info
             ^-- skip 2 -------------^
```

`CtxInfo` 的调用深度与包级函数相同（`CtxLogger(ctx).Info`），共用同一个默认值。直接持有实例调用
`log.Info()` 少一层，需要 `Builder.CallerSkip(1)`；自己再包一层封装则相应 +1。默认值偏向包级用法，
因为 hive 内部与多数业务代码都通过包级函数打日志——它应当服务于最常见的调用形态。

---

## 9. 陷阱

| 现象 | 原因 |
|------|------|
| caller 指向 logger 内部 | `CallerSkip` 与调用方式不匹配，见第 8 节 |
| 日志没写进文件 | file 输出带缓冲，退出或读文件前需 `Sync()`/`Close()`；`os.Exit` 跳过 defer |
| 请求级字段丢了 | 忘了 `SetCtxLogger`，`CtxXxx` 静默降级到全局 logger |
| console 格式写进文件后有乱码 | 用了 `ConsoleFormat()`（带 ANSI 颜色），文件应该用 `Plain()` |
| Debug 关着但仍有开销 | Go 的参数先求值，`zap.String("k", expensive())` 里的 `expensive()` 一定会跑。用 `zap.Stringer` 惰性求值，或先判级别 |
| `Rotate()` 切了两次 | `Close()` 幂等，`Rotate()` **不**幂等，见第 5 节 |
| `WrapZapLogger` 的 `Fatal` 杀掉了测试进程 | 输出与终止行为归被包装者所有，本包不介入；测试中加 `zap.WithFatalHook(zapcore.WriteThenPanic)` |
