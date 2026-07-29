package logger

import (
	"context"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// newExampleLogger 构造一个输出确定的 stdout logger：去掉时间戳、caller 与 stacktrace，
// 这样 Example 的 Output 断言才稳定。
func newExampleLogger() Logger {
	log, err := NewBuilder().
		JSON().
		Level(zapcore.DebugLevel).
		DisableCaller().
		DisableStacktrace().
		CustomizeEncoder(func(c *zapcore.EncoderConfig) { c.TimeKey = "" }).
		ConsoleOutput(false).
		Build()
	if err != nil {
		panic(err)
	}
	return log
}

// useExampleGlobal 把全局 logger 临时换成确定输出的版本，返回还原函数。
func useExampleGlobal() func() {
	prev := globalLogger
	globalLogger = newExampleLogger()
	return func() { globalLogger = prev }
}

// 全局 logger 开箱即用，无需任何初始化。
func Example() {
	defer useExampleGlobal()()

	Info("application started", zap.String("version", "v1.0.0"))
	Warn("cache miss", zap.String("key", "user:42"))

	// Output:
	// {"level":"info","msg":"application started","version":"v1.0.0"}
	// {"level":"warn","msg":"cache miss","key":"user:42"}
}

// With 派生出带固定 fields 的子 logger，原 logger 不受影响。
func ExampleLogger_With() {
	log := newExampleLogger()
	defer func() { _ = log.Close() }()

	authLog := log.With(zap.String("module", "auth"))
	authLog.Info("user authenticated", zap.String("user_id", "u-1"))
	log.Info("unrelated entry")

	// Output:
	// {"level":"info","msg":"user authenticated","module":"auth","user_id":"u-1"}
	// {"level":"info","msg":"unrelated entry"}
}

// SetCtxLogger 让一条调用链携带自己的 logger，下游只依赖 ctx。
func ExampleSetCtxLogger() {
	defer useExampleGlobal()()

	// ctx 中没有 logger 时降级到全局 logger
	CtxInfo(context.Background(), "global fallback")

	// 放入请求级 logger 后，预置字段自动跟随整条链路
	reqLog := Default().With(zap.String("req_id", "r-1"))
	ctx := SetCtxLogger(context.Background(), reqLog)
	CtxInfo(ctx, "handling request")
	CtxWarn(ctx, "slow query", zap.Int("cost_ms", 320))

	// Output:
	// {"level":"info","msg":"global fallback"}
	// {"level":"info","msg":"handling request","req_id":"r-1"}
	// {"level":"warn","msg":"slow query","req_id":"r-1","cost_ms":320}
}

// 把 noop logger 放进 ctx，可以单独静音某条链路（例如健康检查探针）。
func ExampleNewNoopLogger() {
	defer useExampleGlobal()()

	quiet := SetCtxLogger(context.Background(), NewNoopLogger())
	CtxInfo(quiet, "this is dropped")

	CtxInfo(context.Background(), "this is kept")

	// Output:
	// {"level":"info","msg":"this is kept"}
}
