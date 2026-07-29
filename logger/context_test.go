package logger

import (
	"context"
	"strings"
	"testing"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

func TestSetCtxLogger_RoundTrip(t *testing.T) {
	want, _ := newObserved(zapcore.DebugLevel)
	ctx := SetCtxLogger(context.Background(), want)

	if got := CtxLogger(ctx); got != want {
		t.Errorf("CtxLogger() = %v, want the logger set by SetCtxLogger", got)
	}
}

func TestCtxLogger_FallsBackToGlobal(t *testing.T) {
	global, _ := newObserved(zapcore.DebugLevel)
	withGlobal(t, global)

	if got := CtxLogger(context.Background()); got != global {
		t.Errorf("CtxLogger() on a bare context = %v, want the global logger", got)
	}
}

func TestCtxLogger_NilContext(t *testing.T) {
	global, _ := newObserved(zapcore.DebugLevel)
	withGlobal(t, global)

	if got := CtxLogger(nil); got != global { //nolint:staticcheck // SA1012: 就是要验证 nil ctx 的容错
		t.Errorf("CtxLogger(nil) = %v, want the global logger", got)
	}
}

func TestSetCtxLogger_NilContextUsesBackground(t *testing.T) {
	want, _ := newObserved(zapcore.DebugLevel)

	ctx := SetCtxLogger(nil, want) //nolint:staticcheck // SA1012: 就是要验证 nil ctx 的容错
	if ctx == nil {
		t.Fatalf("SetCtxLogger(nil, l) returned a nil context")
	}
	if got := CtxLogger(ctx); got != want {
		t.Errorf("CtxLogger() = %v, want the logger just set", got)
	}
}

func TestSetCtxLogger_NilLoggerIsIgnored(t *testing.T) {
	global, _ := newObserved(zapcore.DebugLevel)
	withGlobal(t, global)

	base := context.Background()
	ctx := SetCtxLogger(base, nil)

	if ctx != base {
		t.Errorf("SetCtxLogger(ctx, nil) should return ctx unchanged")
	}
	if got := CtxLogger(ctx); got != global {
		t.Errorf("CtxLogger() = %v, want fallback to the global logger", got)
	}
}

func TestSetCtxLogger_InnerOverridesOuter(t *testing.T) {
	outer, _ := newObserved(zapcore.DebugLevel)
	inner, _ := newObserved(zapcore.DebugLevel)

	ctx := SetCtxLogger(context.Background(), outer)
	if got := CtxLogger(ctx); got != outer {
		t.Fatalf("outer logger not visible")
	}

	nested := SetCtxLogger(ctx, inner)
	if got := CtxLogger(nested); got != inner {
		t.Errorf("inner SetCtxLogger should shadow the outer one")
	}
	// 外层 ctx 不受影响
	if got := CtxLogger(ctx); got != outer {
		t.Errorf("outer context must stay unchanged")
	}
}

func TestSetCtxLogger_SurvivesDerivedContexts(t *testing.T) {
	want, _ := newObserved(zapcore.DebugLevel)
	ctx := SetCtxLogger(context.Background(), want)

	derived, cancel := context.WithCancel(ctx)
	defer cancel()
	derived = context.WithValue(derived, struct{ k string }{"unrelated"}, 1)

	if got := CtxLogger(derived); got != want {
		t.Errorf("logger should survive context derivation, got %v", got)
	}
}

// foreignCtxLogger 模拟另一个包里同名同形状的 context key 类型。
// Go 的类型是名义等价的，因此它与本包的 ctxLogger 互不干扰。
type foreignCtxLogger struct{}

func TestCtxLogger_KeyDoesNotCollide(t *testing.T) {
	global, _ := newObserved(zapcore.DebugLevel)
	withGlobal(t, global)

	other, _ := newObserved(zapcore.DebugLevel)
	ctx := context.WithValue(context.Background(), foreignCtxLogger{}, other)

	if got := CtxLogger(ctx); got != global {
		t.Errorf("a same-shaped key from another package must not be picked up, got %v", got)
	}
}

func TestCtxFunctions_UseContextLogger(t *testing.T) {
	global, globalLogs := newObserved(zapcore.DebugLevel)
	withGlobal(t, global)

	scoped, scopedLogs := newObserved(zapcore.DebugLevel)
	ctx := SetCtxLogger(context.Background(), scoped)

	CtxDebug(ctx, "d")
	CtxInfo(ctx, "i", zap.String("k", "v"))
	CtxWarn(ctx, "w")
	CtxError(ctx, "e")

	if globalLogs.Len() != 0 {
		t.Errorf("global logger received %d entries, want 0", globalLogs.Len())
	}

	entries := scopedLogs.All()
	if len(entries) != 4 {
		t.Fatalf("scoped logger got %d entries, want 4", len(entries))
	}
	want := []string{"debug", "info", "warn", "error"}
	for i, e := range entries {
		if e.Level.String() != want[i] {
			t.Errorf("entry %d level = %s, want %s", i, e.Level, want[i])
		}
	}
	if entries[1].ContextMap()["k"] != "v" {
		t.Errorf("fields were not forwarded, got %v", entries[1].ContextMap())
	}
}

func TestCtxFunctions_FallBackToGlobal(t *testing.T) {
	global, logs := newObserved(zapcore.DebugLevel)
	withGlobal(t, global)

	ctx := context.Background()
	CtxDebug(ctx, "d")
	CtxInfo(ctx, "i")
	CtxWarn(ctx, "w")
	CtxError(ctx, "e")

	if logs.Len() != 4 {
		t.Errorf("global logger got %d entries, want 4", logs.Len())
	}
}

func TestCtxLogger_CarriesPresetFields(t *testing.T) {
	// 这是 ctx logger 的主要用途：让一条链路自动带上请求级字段
	base, logs := newObserved(zapcore.DebugLevel)
	reqLog := base.With(zap.String("req_id", "r-1"))
	ctx := SetCtxLogger(context.Background(), reqLog)

	CtxInfo(ctx, "handling")

	if got := logs.All()[0].ContextMap()["req_id"]; got != "r-1" {
		t.Errorf("req_id = %v, want r-1", got)
	}
}

func TestCtxLogger_NoopSilencesOneRequest(t *testing.T) {
	global, logs := newObserved(zapcore.DebugLevel)
	withGlobal(t, global)

	quiet := SetCtxLogger(context.Background(), NewNoopLogger())
	CtxInfo(quiet, "should be dropped")
	CtxError(quiet, "also dropped")

	// 其它链路不受影响
	CtxInfo(context.Background(), "still logged")

	if logs.Len() != 1 {
		t.Errorf("global logger got %d entries, want 1", logs.Len())
	}
}

func TestCtxFatal(t *testing.T) {
	exited := withExitFunc(t)
	log, read := newFileLogger(t, func(b *Builder) { b.FatalBehavior(FatalExit) })
	ctx := SetCtxLogger(context.Background(), log)

	CtxFatal(ctx, "ctx fatal")

	called, code := exited()
	if !called || code != 1 {
		t.Errorf("CtxFatal exit called=%v code=%d, want true/1", called, code)
	}
	if out := read(); !strings.Contains(out, "ctx fatal") {
		t.Errorf("fatal entry missing, got:\n%s", out)
	}
}

func TestCtxFunctions_CallerSkip(t *testing.T) {
	// Ctx* 与包级函数的调用深度一致，默认 CallerSkip=2 同样适用
	log, read := newFileLogger(t, nil)
	ctx := SetCtxLogger(context.Background(), log)

	CtxInfo(ctx, "from ctx helper")

	if out := read(); !strings.Contains(out, "context_test.go") {
		t.Errorf("CtxInfo should report the call site as caller, got:\n%s", out)
	}
}
