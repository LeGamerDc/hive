// Package logger 提供一个基于 zap 的轻量结构化日志库。
//
// 包由三层组成：
//   - option（config.go）：Config / OutputConfig 等纯数据配置；
//   - builder（builder.go）：fluent API，把配置组装成 zap core 并产出 Logger；
//   - impl（logger.go）：loggerImpl，Builder 产物的实现。
//
// 在此之上提供两组便捷入口：
//   - 全局 logger（global.go）：包级 Debug/Info/Warn/Error/Fatal，默认写 stdout/stderr；
//   - context logger（context.go）：SetCtxLogger 把 Logger 放进 ctx，CtxInfo 等按 ctx 取用，
//     取不到时降级到全局 logger。
//
// 日志级别、字段构造器等一律直接使用 zap 的类型（zapcore.Level、zap.Field、
// zap.AtomicLevel），本包不做同义封装。设计取舍见 README.md。
//
// # 全局 logger
//
// 无需初始化——包加载时就已有一个可用的全局 logger（JSON、InfoLevel，Info/Warn 走 stdout、
// Error 及以上走 stderr）：
//
//	logger.Info("application started", zap.String("version", "v1.0.0"))
//
// msg 是稳定的描述性文本（不是 format string），可变部分放 fields，这样同一类日志才能按 msg 聚合。
//
// 需要写文件时，在 main 启动阶段替换一次全局 logger。SetGlobalLogger 无同步保护，
// 之后不应再替换（见其文档）；os.Exit 会跳过 defer，因此必须显式 Close 以 flush 缓冲：
//
//	func main() {
//	    log, err := logger.NewBuilder().
//	        JSON().
//	        FileOutput("/var/log/app", "app").
//	        Rotation(100, 30, 10, true).
//	        Build()
//	    if err != nil {
//	        panic(err)
//	    }
//	    logger.SetGlobalLogger(log)
//
//	    code := run()
//	    _ = logger.Close() // os.Exit 跳过 defer，必须显式 flush
//	    os.Exit(code)
//	}
//
// 包级入口：Debug / Info / Warn / Error / Fatal / Default / SetGlobalLogger / Sync / Rotate / Close。
//
// # Context logger
//
// SetCtxLogger 把一个 Logger 绑在调用链上，下游用 CtxXxx 取用，不必把 Logger 一路传参：
//
//	// 入口（HTTP middleware / gRPC interceptor）准备一次
//	reqLog := logger.Default().With(zap.String("req_id", reqID))
//	ctx = logger.SetCtxLogger(ctx, reqLog)
//
//	// 调用链任意深度
//	func queryDB(ctx context.Context) {
//	    logger.CtxInfo(ctx, "querying")                  // 自动带上 req_id
//	    logger.CtxWarn(ctx, "slow", zap.Int("ms", 320))
//	}
//
//	// 静音一条链路（例如健康检查探针）
//	quiet := logger.SetCtxLogger(ctx, logger.NewNoopLogger())
//
// ctx 里没有 logger 时 CtxXxx 静默降级到全局 logger，因此忘记 SetCtxLogger 的表现是
// 「日志还在，但请求级字段没了」。
//
// 入口：SetCtxLogger / CtxLogger / CtxDebug / CtxInfo / CtxWarn / CtxError / CtxFatal。
//
// # 构建自己的 Logger
//
// Builder 是 fluent 的，除 Build 外都返回自身。几种典型配置：
//
//	// 生产：单文件 + 轮转
//	logger.NewBuilder().
//	    Level(zapcore.InfoLevel).JSON().
//	    FileOutput("/var/log/app", "app").Rotation(100, 30, 10, true).
//	    Build()
//
//	// 常规与错误分文件（OutputLevelRange 作用于最近一次输出）
//	logger.NewBuilder().
//	    Level(zapcore.InfoLevel).JSON().
//	    FileOutput("/var/log/app", "std").
//	    OutputLevelRange(zapcore.DebugLevel, zapcore.WarnLevel).
//	    FileOutput("/var/log/app", "err").
//	    OutputLevelRange(zapcore.ErrorLevel, zapcore.FatalLevel).
//	    Build()
//
//	// 开发：彩色 console
//	logger.NewBuilder().
//	    Level(zapcore.DebugLevel).ConsoleFormat().Development().
//	    ConsoleOutput(false).
//	    Build()
//
//	// 测试：断言日志内容
//	core, logs := observer.New(zapcore.DebugLevel)
//	prev := logger.Default()
//	logger.SetGlobalLogger(logger.WrapZapLogger(zap.New(core)))
//	t.Cleanup(func() { logger.SetGlobalLogger(prev) })
//
// 各 Option 的适用场景：
//
//	JSON()             日志采集系统（默认）
//	ConsoleFormat()    终端调试；带 ANSI 颜色，写文件会混入转义序列
//	Plain()            写文件又想要可读文本时用它（console 格式去掉颜色）
//	Level(l)           全局最小级别；运行时调级用 LevelController.AtomicLevel()
//	FileOutput()       落盘；配合 Rotation()/RotateOnClose() 控制轮转
//	ConsoleOutput()    stdout/stderr；配合 OutputLevelRange() 做级别分流
//	AddFileOutput()    参数已在 FileConfig 中给全（如配置文件反序列化得到）时用它
//	OutputLevelRange() 把最近一次输出限制在级别区间内，与全局 Level 组合生效
//	FatalBehavior()    默认 FatalExit；测试里用 FatalPanic，只想告警用 FatalLog
//	Development()      开发模式，错误信息更详细
//	CallerSkip(n)      调用方式不是「包级函数」时修正 caller，见 CallerSkip 文档
//	DisableCaller()    极端 hot path 上省掉 runtime.Caller 开销
//	StacktraceLevel()  自动附加 stacktrace 的起始级别（默认 Error）；DisableStacktrace() 关闭
//	TimeLayout()       自定义时间格式；更彻底的定制用 CustomizeEncoder()
//
// 未配置任何 output 时 Build 返回 ErrNoOutput；file 输出的 path/name 为空则返回
// ErrEmptyPath / ErrEmptyName。三者均可用 errors.Is 判定。
package logger

import (
	"errors"
	"os"
	"sync/atomic"

	"go.uber.org/zap"
)

// Logger 是结构化日志的核心接口。
//
// 调用约定：
//   - Debug/Info/Warn/Error：写入缓冲，file 输出为异步 flush；
//   - Fatal：先同步 flush，再执行 FatalBehavior（退出 / panic / 仅记录）；
//   - With：同步调用，返回新的 Logger 实例（不可变设计，原实例不变）；
//   - Sync/Rotate/Close：同步阻塞。
type Logger interface {
	// Debug 等日志方法的 msg 是描述性文本（不是 format string），
	// fields 为结构化字段，用 zap.String()、zap.Int() 等构造。
	Debug(msg string, fields ...zap.Field)
	Info(msg string, fields ...zap.Field)
	Warn(msg string, fields ...zap.Field)
	Error(msg string, fields ...zap.Field)
	Fatal(msg string, fields ...zap.Field)

	// With 追加预置 fields，返回新的 Logger 实例。
	With(fields ...zap.Field) Logger

	// Sync 把缓冲 flush 到底层输出。
	Sync() error
	// Rotate 手动触发所有支持切割的输出目标进行日志轮转。
	Rotate() error
	// Close 关闭 logger 并释放资源（幂等）。
	Close() error
}

// LevelController 由支持运行时调整日志级别的 Logger 实现，即 Builder 构造的 logger。
//
// 它不在 Logger 接口里：noop logger 与 WrapZapLogger 的产物上「调整级别」没有确切语义，
// 放进主接口只会逼它们提供假实现。用类型断言获取：
//
//	if lc, ok := log.(logger.LevelController); ok {
//	    lc.AtomicLevel().SetLevel(zapcore.DebugLevel)
//	}
type LevelController interface {
	// AtomicLevel 返回驱动该 logger 所有输出的 zap.AtomicLevel。
	//
	// 它既是 zapcore.LevelEnabler，也是 http.Handler（GET 读级别、PUT 改级别），
	// 因此可以直接挂到内部调试端点上做线上动态调级：
	//
	//	mux.Handle("/loglevel", lc.AtomicLevel())
	AtomicLevel() zap.AtomicLevel
}

// closableSyncer 是 loggerImpl 在 Rotate()/Close() 时统一管理的输出 syncer。
type closableSyncer interface {
	Rotate() error // 触发底层 rotate（不支持时为 no-op）
	Close() error  // 释放输出：停止 buffered goroutine 并关闭底层文件
}

// loggerImpl 是 Builder 产物的 Logger 实现：它拥有自己的输出，因此负责这些输出的
// 级别控制、轮转与关闭。包装外部 zap.Logger 的场景见 wrappedLogger。
type loggerImpl struct {
	// core 是底层 zap logger，预置 fields 也在它身上（见 With）。
	core    *zap.Logger
	level   zap.AtomicLevel  // 动态级别开关，与所有 core 共享
	outputs []closableSyncer // 受管理的输出（Rotate/Close 使用）

	// fatalBehavior 决定 Fatal 写入并 flush 之后做什么。底层 core 装有
	// continueAfterFatal 钩子，core.Fatal 不会自行终止，控制权总会回到这里。
	fatalBehavior FatalBehavior
	// closed 在 Builder 构造时分配并在 With 派生实例间共享，保证 Close() 幂等。
	closed *atomic.Bool
}

// exitFunc 用于 Fatal 退出，便于测试中替换。
var exitFunc = os.Exit

// 确保 loggerImpl 实现了 Logger 与 LevelController 接口。
var (
	_ Logger          = (*loggerImpl)(nil)
	_ LevelController = (*loggerImpl)(nil)
)

// With 创建一个带额外预置 fields 的新 Logger，原 logger 保持不变。
//
// 预置 fields 下沉给 zap：core.With 会把它们一次性预编码进 encoder 缓冲，
// 之后每条日志只拷贝这段已编码前缀，不必在每次打日志时重新合并、重新编码。
// 派生实例因此持有自己的 *zap.Logger，但共享级别开关、受管输出与关闭状态。
func (l *loggerImpl) With(fields ...zap.Field) Logger {
	if len(fields) == 0 {
		return l
	}

	derived := *l // level / outputs / fatalBehavior / closed 按值继承，closed 仍是同一指针
	derived.core = l.core.With(fields...)
	return &derived
}

// Debug 记录 DebugLevel 的日志。级别判断委托给 zap core（共用同一份 AtomicLevel）。
func (l *loggerImpl) Debug(msg string, fields ...zap.Field) {
	l.core.Debug(msg, fields...)
}

// Info 记录 InfoLevel 的日志。
func (l *loggerImpl) Info(msg string, fields ...zap.Field) {
	l.core.Info(msg, fields...)
}

// Warn 记录 WarnLevel 的日志。
func (l *loggerImpl) Warn(msg string, fields ...zap.Field) {
	l.core.Warn(msg, fields...)
}

// Error 记录 ErrorLevel 的日志。
func (l *loggerImpl) Error(msg string, fields ...zap.Field) {
	l.core.Error(msg, fields...)
}

// Fatal 记录 FatalLevel 的日志，先 flush 缓冲，再执行 FatalBehavior。
//
// 底层 core 装有 continueAfterFatal 钩子，core.Fatal 只写入不终止，因此这里能可靠地
// Sync 后再决定退出/panic/继续，保证带缓冲的 file 输出也不会丢掉 Fatal 这一条。
func (l *loggerImpl) Fatal(msg string, fields ...zap.Field) {
	l.core.Fatal(msg, fields...)

	// 契约：Fatal 写入后总是先 flush，再执行 FatalBehavior。
	_ = l.Sync()
	switch l.fatalBehavior {
	case FatalExit:
		exitFunc(1)
	case FatalPanic:
		panic(msg)
	}
	// FatalLog：仅记录并已 flush，正常返回。
}

// Sync flush 所有缓冲的日志条目，应用退出前应调用。
func (l *loggerImpl) Sync() error {
	return l.core.Sync()
}

// Rotate 手动触发所有支持切割的输出目标进行日志轮转。
//
// 每个输出都会被尝试轮转，不因其中一个失败而中断；多个错误用 errors.Join 合并返回。
func (l *loggerImpl) Rotate() error {
	// 确保缓冲中的日志已写入底层输出
	_ = l.Sync()

	errs := make([]error, 0, len(l.outputs))
	for _, o := range l.outputs {
		errs = append(errs, o.Rotate())
	}
	return errors.Join(errs...)
}

// Close 关闭 logger 并释放资源。
//
// 幂等：所有 With 派生实例共享同一份 closed 状态，重复 Close 只真正执行一次，
// 避免多触发一次 RotateOnClose 轮转或重复关闭文件。
//
// 每个输出都会被关闭，不因其中一个失败而漏关；flush 与各输出的错误用 errors.Join 合并返回。
func (l *loggerImpl) Close() error {
	if !l.closed.CompareAndSwap(false, true) {
		return nil
	}

	errs := make([]error, 0, len(l.outputs)+1)
	errs = append(errs, l.Sync())
	for _, o := range l.outputs {
		// Close 会停止 buffered flush goroutine、按需触发 RotateOnClose，并关闭底层文件句柄。
		errs = append(errs, o.Close())
	}
	return errors.Join(errs...)
}

// AtomicLevel 返回驱动该 logger 的级别开关（实现 LevelController）。
// 派生实例与原实例共享同一个开关，改一处即对整组生效。
func (l *loggerImpl) AtomicLevel() zap.AtomicLevel {
	return l.level
}

// wrappedLogger 把一个外部的 *zap.Logger 适配成本包的 Logger。
//
// 它只做转发：输出、级别与 Fatal 行为都归被包装的 zap.Logger 所有，本包既不管理
// 也不代为改写。因此它不实现 LevelController，Close 只 flush 而不关闭任何输出
// （关闭我们并不拥有的 os.Stdout 或他人的文件句柄是错的）。
type wrappedLogger struct {
	z *zap.Logger
}

var _ Logger = wrappedLogger{}

// WrapZapLogger 把已有的 *zap.Logger 包装为本包的 Logger。
//
// 适合已经持有 zap logger、但希望复用本包接口与全局/context 入口的场景，
// 测试中配合 zaptest/observer 尤其方便。
//
// 三点差异需要注意：
//   - 不实现 LevelController：级别完全由被包装 zap.Logger 自己的 core 决定；
//   - Rotate 是 no-op、Close 只做 Sync：输出不归本包管理；
//   - Fatal 的终止行为完全交给被包装的 zap.Logger（**默认会 os.Exit**），本包不介入。
func WrapZapLogger(l *zap.Logger) Logger {
	return wrappedLogger{z: l}
}

// Debug 转发给被包装的 zap.Logger。
func (w wrappedLogger) Debug(msg string, fields ...zap.Field) { w.z.Debug(msg, fields...) }

// Info 转发给被包装的 zap.Logger。
func (w wrappedLogger) Info(msg string, fields ...zap.Field) { w.z.Info(msg, fields...) }

// Warn 转发给被包装的 zap.Logger。
func (w wrappedLogger) Warn(msg string, fields ...zap.Field) { w.z.Warn(msg, fields...) }

// Error 转发给被包装的 zap.Logger。
func (w wrappedLogger) Error(msg string, fields ...zap.Field) { w.z.Error(msg, fields...) }

// Fatal 转发给被包装的 zap.Logger，终止行为由后者决定（默认 os.Exit）。
func (w wrappedLogger) Fatal(msg string, fields ...zap.Field) { w.z.Fatal(msg, fields...) }

// With 借助 zap 自身的 With 派生，返回同样是 wrappedLogger 的新实例。
func (w wrappedLogger) With(fields ...zap.Field) Logger {
	if len(fields) == 0 {
		return w
	}
	return wrappedLogger{z: w.z.With(fields...)}
}

// Sync flush 被包装 logger 的缓冲。
func (w wrappedLogger) Sync() error { return w.z.Sync() }

// Rotate 是 no-op：输出不归本包管理，无从轮转。
func (w wrappedLogger) Rotate() error { return nil }

// Close 只做 Sync：不关闭并不属于本包的输出。
func (w wrappedLogger) Close() error { return w.z.Sync() }
