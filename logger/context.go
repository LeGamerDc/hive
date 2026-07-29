package logger

import (
	"context"

	"go.uber.org/zap"
)

// ctxLogger 是 Logger 存入 context 时使用的 key 类型。
//
// 用包内私有的空结构体作 key：零内存开销，且类型唯一，不可能与其他包的
// context key 冲突（即便对方也叫 ctxLogger，类型也不相等）。
type ctxLogger struct{}

// SetCtxLogger 返回一个携带指定 Logger 的新 context。
//
// 用途是让一次调用链携带自己的 logger —— 比如按租户写到不同文件、
// 或预置一批请求级 fields —— 而不必把 Logger 一路作为参数往下传：
//
//	reqLog := logger.Default().With(zap.String("req_id", id))
//	ctx = logger.SetCtxLogger(ctx, reqLog)
//	// 下游任意深度：
//	logger.CtxInfo(ctx, "handling")   // 自动带上 req_id
//
// ctx 为 nil 时以 context.Background() 为基；l 为 nil 时原样返回 ctx
// （下游取不到就会降级到全局 logger）。
func SetCtxLogger(ctx context.Context, l Logger) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if l == nil {
		return ctx
	}
	return context.WithValue(ctx, ctxLogger{}, l)
}

// CtxLogger 取出 ctx 中由 SetCtxLogger 设置的 Logger。
// ctx 为 nil、未设置过、或存的是 nil Logger 时，降级返回全局 logger。
//
// 返回值永不为 nil，可直接调用。
func CtxLogger(ctx context.Context) Logger {
	if ctx == nil {
		return globalLogger
	}
	if l, ok := ctx.Value(ctxLogger{}).(Logger); ok && l != nil {
		return l
	}
	return globalLogger
}

// CtxDebug 用 ctx 中的 Logger（没有则用全局 logger）记录 DebugLevel 日志。
func CtxDebug(ctx context.Context, msg string, fields ...zap.Field) {
	CtxLogger(ctx).Debug(msg, fields...)
}

// CtxInfo 用 ctx 中的 Logger（没有则用全局 logger）记录 InfoLevel 日志。
func CtxInfo(ctx context.Context, msg string, fields ...zap.Field) {
	CtxLogger(ctx).Info(msg, fields...)
}

// CtxWarn 用 ctx 中的 Logger（没有则用全局 logger）记录 WarnLevel 日志。
func CtxWarn(ctx context.Context, msg string, fields ...zap.Field) {
	CtxLogger(ctx).Warn(msg, fields...)
}

// CtxError 用 ctx 中的 Logger（没有则用全局 logger）记录 ErrorLevel 日志。
func CtxError(ctx context.Context, msg string, fields ...zap.Field) {
	CtxLogger(ctx).Error(msg, fields...)
}

// CtxFatal 用 ctx 中的 Logger（没有则用全局 logger）记录 FatalLevel 日志，
// flush 后执行该 Logger 的 FatalBehavior（默认退出进程）。
func CtxFatal(ctx context.Context, msg string, fields ...zap.Field) {
	CtxLogger(ctx).Fatal(msg, fields...)
}
