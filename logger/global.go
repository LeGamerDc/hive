package logger

import (
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// globalLogger 是全局 logger 实例，包级 Debug/Info/... 与 context logger 的兜底都用它。
//
// 并发约定：这是一个普通变量，读写均无锁、无原子保护。SetGlobalLogger 只应在程序
// 启动阶段调用一次，之后全程只读；这样包级入口就是一次无同步的接口读，可用于 hot path。
// 在有其他 goroutine 正在打日志时替换它会触发数据竞争。
var globalLogger Logger = newDefaultLogger()

// newDefaultLogger 构造默认全局 logger：JSON 编码、Info 级别、带 caller，
// Info/Warn 写 stdout，Error 及以上写 stderr。
//
// 之所以拆成两路 console 输出，是为了让错误日志天然进入 stderr，
// 便于容器/进程管理器按流分流，而不必解析日志内容。
func newDefaultLogger() Logger {
	l, err := NewBuilder().
		JSON().
		Level(zapcore.InfoLevel).
		ConsoleOutput(false).OutputLevelRange(zapcore.DebugLevel, zapcore.WarnLevel).
		ConsoleOutput(true).OutputLevelRange(zapcore.ErrorLevel, zapcore.FatalLevel).
		Build()
	if err != nil {
		// 不可达：console 输出没有任何 I/O 前置条件，Build 只会因「无 output」失败。
		// 仍然兜底成 noop，避免包初始化期 panic 让整个进程起不来。
		return NewNoopLogger()
	}
	return l
}

// Default 返回当前的全局 logger。
//
// 全局 logger 在包加载时即初始化为默认的 stdout/stderr logger，因此永不为 nil。
func Default() Logger {
	return globalLogger
}

// SetGlobalLogger 替换全局 logger，传入 nil 时忽略本次调用。
//
// 并发警告：本函数不做任何同步，见 globalLogger 的并发约定。
// 安全用法：仅在程序启动阶段调用一次，随后只读使用。
//
// 示例：
//
//	log, err := logger.NewBuilder().JSON().FileOutput("/var/log/app", "app").Build()
//	if err != nil {
//	    panic(err)
//	}
//	logger.SetGlobalLogger(log)
//	defer logger.Close()
func SetGlobalLogger(l Logger) {
	if l == nil {
		return
	}
	globalLogger = l
}

// Debug 使用全局 logger 记录 DebugLevel 日志。
func Debug(msg string, fields ...zap.Field) {
	globalLogger.Debug(msg, fields...)
}

// Info 使用全局 logger 记录 InfoLevel 日志。
func Info(msg string, fields ...zap.Field) {
	globalLogger.Info(msg, fields...)
}

// Warn 使用全局 logger 记录 WarnLevel 日志。
func Warn(msg string, fields ...zap.Field) {
	globalLogger.Warn(msg, fields...)
}

// Error 使用全局 logger 记录 ErrorLevel 日志。
func Error(msg string, fields ...zap.Field) {
	globalLogger.Error(msg, fields...)
}

// Fatal 使用全局 logger 记录 FatalLevel 日志，flush 后执行其 FatalBehavior（默认退出进程）。
func Fatal(msg string, fields ...zap.Field) {
	globalLogger.Fatal(msg, fields...)
}

// Sync flush 全局 logger 的缓冲，建议在进程退出前调用。
func Sync() error {
	return globalLogger.Sync()
}

// Rotate 手动触发全局 logger 的日志轮转。
func Rotate() error {
	return globalLogger.Rotate()
}

// Close 关闭全局 logger 并释放资源（幂等）。调用后不应继续使用全局 logger。
func Close() error {
	return globalLogger.Close()
}
