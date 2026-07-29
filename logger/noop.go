package logger

import "go.uber.org/zap"

// noopLogger 是 Logger 的空实现，所有方法均为 no-op 并立即返回。
// 用于测试、基准对照，或需要显式关闭日志的场景。
type noopLogger struct{}

// noopInstance 是共享的 noop 实例：无状态，可安全并发复用，避免重复分配。
var noopInstance Logger = noopLogger{}

// NewNoopLogger 返回一个什么都不做的 Logger。
//
// 返回的是共享单例（noopLogger 无状态），多次调用不会额外分配。
//
// 示例：
//
//	logger.SetGlobalLogger(logger.NewNoopLogger()) // 测试中彻底静音日志
func NewNoopLogger() Logger {
	return noopInstance
}

// Debug 是 no-op。
func (noopLogger) Debug(_ string, _ ...zap.Field) {}

// Info 是 no-op。
func (noopLogger) Info(_ string, _ ...zap.Field) {}

// Warn 是 no-op。
func (noopLogger) Warn(_ string, _ ...zap.Field) {}

// Error 是 no-op。
func (noopLogger) Error(_ string, _ ...zap.Field) {}

// Fatal 是 no-op：既不 exit 也不 panic。
func (noopLogger) Fatal(_ string, _ ...zap.Field) {}

// With 返回同一个 noop 实例。
func (n noopLogger) With(_ ...zap.Field) Logger { return n }

// Sync 是 no-op。
func (noopLogger) Sync() error { return nil }

// Rotate 是 no-op。
func (noopLogger) Rotate() error { return nil }

// Close 是 no-op。
func (noopLogger) Close() error { return nil }
