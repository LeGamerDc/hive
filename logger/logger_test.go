package logger

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

func TestLogger_LevelFiltering(t *testing.T) {
	log, read := newFileLogger(t, func(b *Builder) { b.Level(zapcore.WarnLevel) })

	log.Debug("debug msg")
	log.Info("info msg")
	log.Warn("warn msg")
	log.Error("error msg")

	out := read()
	for _, msg := range []string{"debug msg", "info msg"} {
		if strings.Contains(out, msg) {
			t.Errorf("level=warn should have dropped %q, got:\n%s", msg, out)
		}
	}
	for _, msg := range []string{"warn msg", "error msg"} {
		if !strings.Contains(out, msg) {
			t.Errorf("level=warn should have kept %q, got:\n%s", msg, out)
		}
	}
}

func TestLogger_SetLevel_Dynamic(t *testing.T) {
	log, read := newFileLogger(t, func(b *Builder) { b.Level(zapcore.InfoLevel) })

	ctrl, ok := log.(LevelController)
	if !ok {
		t.Fatalf("logger built by Builder should implement LevelController")
	}
	if got := ctrl.AtomicLevel().Level(); got != zapcore.InfoLevel {
		t.Fatalf("AtomicLevel().Level() = %v, want %v", got, zapcore.InfoLevel)
	}

	log.Debug("before")
	ctrl.AtomicLevel().SetLevel(zapcore.DebugLevel)
	log.Debug("after")

	out := read()
	if strings.Contains(out, "before") {
		t.Errorf("debug entry before SetLevel should be dropped, got:\n%s", out)
	}
	if !strings.Contains(out, "after") {
		t.Errorf("debug entry after SetLevel(Debug) should be kept, got:\n%s", out)
	}
	if got := ctrl.AtomicLevel().Level(); got != zapcore.DebugLevel {
		t.Errorf("AtomicLevel().Level() = %v, want %v", got, zapcore.DebugLevel)
	}
}

func TestLogger_With_Immutable(t *testing.T) {
	base, logs := newObservedImpl(zapcore.DebugLevel)
	child := base.With(zap.String("module", "auth"))

	base.Info("from base")
	child.Info("from child")

	entries := logs.All()
	if len(entries) != 2 {
		t.Fatalf("got %d entries, want 2", len(entries))
	}
	if n := len(entries[0].Context); n != 0 {
		t.Errorf("base logger must stay unchanged, got %d fields: %v", n, entries[0].Context)
	}
	if got := entries[1].ContextMap()["module"]; got != "auth" {
		t.Errorf("child logger module = %v, want auth", got)
	}
}

func TestLogger_With_Chained(t *testing.T) {
	base, logs := newObservedImpl(zapcore.DebugLevel)
	base.With(zap.String("a", "1")).
		With(zap.String("b", "2")).
		Info("chained")

	ctx := logs.All()[0].ContextMap()
	if ctx["a"] != "1" || ctx["b"] != "2" {
		t.Errorf("chained With should accumulate fields, got %v", ctx)
	}
}

func TestLogger_With_NoFieldsReturnsSameInstance(t *testing.T) {
	tests := []struct {
		name string
		make func(zapcore.Level) (Logger, *observer.ObservedLogs)
	}{
		{"loggerImpl", newObservedImpl},
		{"wrappedLogger", newObserved},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			base, _ := tt.make(zapcore.DebugLevel)
			if base.With() != base {
				t.Errorf("With() with no fields should return the receiver itself")
			}
		})
	}
}

func TestLogger_PresetFieldsMergedOnEveryLevel(t *testing.T) {
	// 预置 fields 由 zap core 承载，四个级别都应带上它
	base, logs := newObservedImpl(zapcore.DebugLevel)
	log := base.With(zap.String("preset", "p"))

	log.Debug("d", zap.Int("n", 1))
	log.Info("i", zap.Int("n", 2))
	log.Warn("w", zap.Int("n", 3))
	log.Error("e", zap.Int("n", 4))

	entries := logs.All()
	if len(entries) != 4 {
		t.Fatalf("got %d entries, want 4", len(entries))
	}
	for i, e := range entries {
		ctx := e.ContextMap()
		if ctx["preset"] != "p" {
			t.Errorf("entry %d lost the preset field: %v", i, ctx)
		}
		if ctx["n"] != int64(i+1) {
			t.Errorf("entry %d call field n = %v, want %d", i, ctx["n"], i+1)
		}
	}
}

func TestLogger_PresetFieldsWithoutCallFields(t *testing.T) {
	// 只有预置 fields、本次调用不带 fields
	base, logs := newObservedImpl(zapcore.DebugLevel)
	base.With(zap.String("preset", "p")).Info("no call fields")

	entry := logs.All()[0]
	if len(entry.Context) != 1 || entry.Context[0].Key != "preset" {
		t.Errorf("want exactly the preset field, got %v", entry.Context)
	}
}

func TestWrappedLogger_WithDelegatesToZap(t *testing.T) {
	base, logs := newObserved(zapcore.DebugLevel)
	base.With(zap.String("a", "1")).With(zap.String("b", "2")).Info("wrapped child")

	ctx := logs.All()[0].ContextMap()
	if ctx["a"] != "1" || ctx["b"] != "2" {
		t.Errorf("wrappedLogger.With should accumulate fields via zap, got %v", ctx)
	}
}

func TestLogger_With_PresetFieldsPrecedeCallFields(t *testing.T) {
	base, logs := newObservedImpl(zapcore.DebugLevel)
	base.With(zap.String("preset", "p")).Info("msg", zap.String("call", "c"))

	entry := logs.All()[0]
	if len(entry.Context) != 2 {
		t.Fatalf("got %d fields, want 2: %v", len(entry.Context), entry.Context)
	}
	if entry.Context[0].Key != "preset" || entry.Context[1].Key != "call" {
		t.Errorf("preset fields must come first, got %v then %v",
			entry.Context[0].Key, entry.Context[1].Key)
	}
}

func TestLogger_AllLevelsReachOutput(t *testing.T) {
	log, logs := newObservedImpl(zapcore.DebugLevel)
	log.Debug("d")
	log.Info("i")
	log.Warn("w")
	log.Error("e")

	got := make([]string, 0, 4)
	for _, e := range logs.All() {
		got = append(got, e.Level.String())
	}
	want := []string{"debug", "info", "warn", "error"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("levels = %v, want %v", got, want)
	}
}

func TestLogger_Fatal_Panic(t *testing.T) {
	log, read := newFileLogger(t, func(b *Builder) { b.FatalBehavior(FatalPanic) })

	defer func() {
		r := recover()
		if r == nil {
			t.Fatalf("FatalPanic should panic")
		}
		if msg, ok := r.(string); !ok || msg != "boom" {
			t.Errorf("panic value = %v, want \"boom\"", r)
		}
		// 契约：panic 之前日志必须已经 flush 落盘
		if out := read(); !strings.Contains(out, "boom") {
			t.Errorf("fatal entry should be flushed before panic, got:\n%s", out)
		}
	}()

	log.Fatal("boom")
}

func TestLogger_Fatal_Log(t *testing.T) {
	exited := withExitFunc(t)
	log, read := newFileLogger(t, func(b *Builder) { b.FatalBehavior(FatalLog) })

	log.Fatal("recorded only")

	if called, _ := exited(); called {
		t.Errorf("FatalLog must not exit")
	}
	if out := read(); !strings.Contains(out, "recorded only") {
		t.Errorf("fatal entry missing, got:\n%s", out)
	}
}

func TestLogger_Fatal_Exit(t *testing.T) {
	exited := withExitFunc(t)
	log, read := newFileLogger(t, func(b *Builder) { b.FatalBehavior(FatalExit) })

	log.Fatal("fatal exit")

	called, code := exited()
	if !called {
		t.Fatalf("FatalExit should call exitFunc")
	}
	if code != 1 {
		t.Errorf("exit code = %d, want 1", code)
	}
	if out := read(); !strings.Contains(out, "fatal exit") {
		t.Errorf("fatal entry should be flushed before exit, got:\n%s", out)
	}
}

func TestLogger_Fatal_WrappedZapNotIntercepted(t *testing.T) {
	// wrappedLogger 只转发，本包完全不介入 Fatal 的终止行为——由被包装的 zap.Logger
	// 自己决定。这里给它装 WriteThenPanic（默认是 os.Exit，会杀掉测试进程），
	// 断言生效的是 zap 的行为、而不是本包的 exitFunc。
	exited := withExitFunc(t)
	core, logs := observer.New(zapcore.DebugLevel)
	log := WrapZapLogger(zap.New(core, zap.WithFatalHook(zapcore.WriteThenPanic)))

	func() {
		defer func() {
			if recover() == nil {
				t.Errorf("underlying zap fatal hook (WriteThenPanic) should have panicked")
			}
		}()
		log.Fatal("wrapped fatal")
	}()

	if called, _ := exited(); called {
		t.Errorf("WrapZapLogger must not run this package's fatal behavior")
	}
	if n := logs.FilterMessage("wrapped fatal").Len(); n != 1 {
		t.Errorf("fatal entry count = %d, want 1", n)
	}
}

func TestLogger_Close_Idempotent(t *testing.T) {
	dir := t.TempDir()
	log, err := NewBuilder().
		JSON().
		FileOutput(dir, "app").
		RotateOnClose(true).
		Build()
	if err != nil {
		t.Fatalf("Build() error = %v", err)
	}

	log.Info("before close")

	if err := log.Close(); err != nil {
		t.Fatalf("first Close() error = %v", err)
	}
	if err := log.Close(); err != nil {
		t.Fatalf("second Close() error = %v", err)
	}

	// RotateOnClose 只应触发一次：目录里除 app.log 外只多出一个归档文件
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir error = %v", err)
	}
	if len(entries) != 2 {
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Errorf("got %d files %v, want 2 (app.log + one rotated archive)", len(entries), names)
	}
}

func TestLogger_Close_SharedByDerivedLoggers(t *testing.T) {
	dir := t.TempDir()
	log, err := NewBuilder().JSON().FileOutput(dir, "app").RotateOnClose(true).Build()
	if err != nil {
		t.Fatalf("Build() error = %v", err)
	}

	child := log.With(zap.String("module", "sub"))
	child.Info("hello")

	if err := child.Close(); err != nil {
		t.Fatalf("child Close() error = %v", err)
	}
	// 派生实例共享 closed 状态，父实例再 Close 不应重复轮转
	if err := log.Close(); err != nil {
		t.Fatalf("parent Close() error = %v", err)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir error = %v", err)
	}
	if len(entries) != 2 {
		t.Errorf("got %d files, want 2 (Close must run exactly once)", len(entries))
	}
}

func TestLogger_Rotate(t *testing.T) {
	dir := t.TempDir()
	log, err := NewBuilder().JSON().FileOutput(dir, "app").Build()
	if err != nil {
		t.Fatalf("Build() error = %v", err)
	}
	t.Cleanup(func() { _ = log.Close() })

	log.Info("first")
	if err := log.Rotate(); err != nil {
		t.Fatalf("Rotate() error = %v", err)
	}
	log.Info("second")
	if err := log.Sync(); err != nil {
		t.Fatalf("Sync() error = %v", err)
	}

	// 轮转后 app.log 只剩轮转之后写入的内容
	current := readLogFile(t, dir, "app")
	if strings.Contains(current, "first") {
		t.Errorf("current log should not contain pre-rotate entry, got:\n%s", current)
	}
	if !strings.Contains(current, "second") {
		t.Errorf("current log should contain post-rotate entry, got:\n%s", current)
	}

	// 轮转产生的归档文件里应当能找到 "first"
	if !archiveContains(t, dir, "first") {
		t.Errorf("rotated archive should contain the pre-rotate entry")
	}
}

// archiveContains 报告 dir 下除 app.log 以外的归档文件中是否出现 want。
func archiveContains(t *testing.T, dir, want string) bool {
	t.Helper()

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir error = %v", err)
	}
	for _, e := range entries {
		if e.Name() == "app.log" {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatalf("ReadFile(%s) error = %v", e.Name(), err)
		}
		if strings.Contains(string(data), want) {
			return true
		}
	}
	return false
}

func TestLogger_Rotate_ConsoleOnlyIsNoop(t *testing.T) {
	// console 输出不受管理（不可轮转），Rotate 应当安静地成功
	var log Logger
	_, _ = captureStdio(t, func() {
		var err error
		log, err = NewBuilder().JSON().ConsoleOutput(false).Build()
		if err != nil {
			t.Errorf("Build() error = %v", err)
			return
		}
		log.Info("hello")
		// os.Stdout.Sync() 在终端/管道上会返回 EINVAL；consoleSyncer 有意吞掉它，
		// 否则 defer log.Close() 会无端报错。
		if err := log.Sync(); err != nil {
			t.Errorf("Sync() on console-only logger error = %v", err)
		}
		if err := log.Rotate(); err != nil {
			t.Errorf("Rotate() on console-only logger error = %v", err)
		}
		if err := log.Close(); err != nil {
			t.Errorf("Close() on console-only logger error = %v", err)
		}
	})
}
