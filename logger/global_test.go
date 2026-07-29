package logger

import (
	"strings"
	"testing"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

func TestDefault_ReadyWithoutInit(t *testing.T) {
	if Default() == nil {
		t.Fatalf("Default() must never be nil — the package initializes a global logger on load")
	}
}

func TestDefaultLogger_SplitsStdoutAndStderr(t *testing.T) {
	stdout, stderr := captureStdio(t, func() {
		// 必须在 captureStdio 内部构建：console syncer 在构建时就捕获了 os.Stdout/os.Stderr
		log := newDefaultLogger()
		if ctrl, ok := log.(LevelController); ok {
			ctrl.AtomicLevel().SetLevel(zapcore.DebugLevel)
		}
		log.Debug("dbg")
		log.Info("inf")
		log.Warn("wrn")
		log.Error("err")
	})

	for _, msg := range []string{"dbg", "inf", "wrn"} {
		if !strings.Contains(stdout, msg) {
			t.Errorf("stdout missing %q, got:\n%s", msg, stdout)
		}
		if strings.Contains(stderr, msg) {
			t.Errorf("stderr must not contain %q, got:\n%s", msg, stderr)
		}
	}
	if !strings.Contains(stderr, "err") {
		t.Errorf("stderr missing error entry, got:\n%s", stderr)
	}
	if strings.Contains(stdout, `"err"`) {
		t.Errorf("stdout must not contain the error entry, got:\n%s", stdout)
	}
}

func TestDefaultLogger_InfoLevelByDefault(t *testing.T) {
	stdout, _ := captureStdio(t, func() {
		log := newDefaultLogger()
		log.Debug("should be dropped")
		log.Info("should appear")
	})

	if strings.Contains(stdout, "should be dropped") {
		t.Errorf("default level should be Info, got:\n%s", stdout)
	}
	if !strings.Contains(stdout, "should appear") {
		t.Errorf("info entry missing, got:\n%s", stdout)
	}
}

func TestSetGlobalLogger(t *testing.T) {
	observed, logs := newObserved(zapcore.DebugLevel)
	withGlobal(t, observed)

	if Default() != observed {
		t.Fatalf("Default() did not return the logger set by SetGlobalLogger")
	}

	replacement, _ := newObserved(zapcore.DebugLevel)
	SetGlobalLogger(replacement)
	if Default() != replacement {
		t.Errorf("SetGlobalLogger did not replace the global logger")
	}
	if logs.Len() != 0 {
		t.Errorf("replacing the global logger should not emit anything")
	}
}

func TestSetGlobalLogger_NilIsIgnored(t *testing.T) {
	observed, _ := newObserved(zapcore.DebugLevel)
	withGlobal(t, observed)

	SetGlobalLogger(nil)

	if Default() != observed {
		t.Errorf("SetGlobalLogger(nil) must keep the previous logger, not install nil")
	}
}

func TestGlobalFunctions(t *testing.T) {
	observed, logs := newObserved(zapcore.DebugLevel)
	withGlobal(t, observed)

	Debug("d", zap.Int("n", 1))
	Info("i")
	Warn("w")
	Error("e")

	entries := logs.All()
	if len(entries) != 4 {
		t.Fatalf("got %d entries, want 4", len(entries))
	}
	want := []string{"debug", "info", "warn", "error"}
	for i, e := range entries {
		if e.Level.String() != want[i] {
			t.Errorf("entry %d level = %s, want %s", i, e.Level, want[i])
		}
	}
	if entries[0].ContextMap()["n"] != int64(1) {
		t.Errorf("fields were not forwarded, got %v", entries[0].ContextMap())
	}
}

func TestGlobalFatal(t *testing.T) {
	exited := withExitFunc(t)
	log, read := newFileLogger(t, func(b *Builder) { b.FatalBehavior(FatalExit) })
	withGlobal(t, log)

	Fatal("global fatal")

	called, code := exited()
	if !called || code != 1 {
		t.Errorf("Fatal() exit called=%v code=%d, want true/1", called, code)
	}
	if out := read(); !strings.Contains(out, "global fatal") {
		t.Errorf("fatal entry missing, got:\n%s", out)
	}
}

func TestGlobalCallerSkip(t *testing.T) {
	// 默认 CallerSkip=2 正好对应 user -> logger.Info -> loggerImpl.Info -> zap
	log, read := newFileLogger(t, nil)
	withGlobal(t, log)

	Info("from package level")

	if out := read(); !strings.Contains(out, "global_test.go") {
		t.Errorf("default CallerSkip should point at the package-level call site, got:\n%s", out)
	}
}

func TestGlobalSyncRotateClose(t *testing.T) {
	log, _ := newFileLogger(t, nil)
	withGlobal(t, log)

	Info("before sync")
	if err := Sync(); err != nil {
		t.Errorf("Sync() error = %v", err)
	}
	if err := Rotate(); err != nil {
		t.Errorf("Rotate() error = %v", err)
	}
	if err := Close(); err != nil {
		t.Errorf("Close() error = %v", err)
	}
	if err := Close(); err != nil {
		t.Errorf("second Close() error = %v, want nil (idempotent)", err)
	}
}

func TestWrapZapLogger(t *testing.T) {
	core, logs := observer.New(zapcore.DebugLevel)
	log := WrapZapLogger(zap.New(core))

	log.Info("wrapped", zap.String("k", "v"))
	log.With(zap.String("mod", "m")).Warn("child")

	entries := logs.All()
	if len(entries) != 2 {
		t.Fatalf("got %d entries, want 2", len(entries))
	}
	if entries[0].ContextMap()["k"] != "v" {
		t.Errorf("fields lost, got %v", entries[0].ContextMap())
	}
	if entries[1].ContextMap()["mod"] != "m" {
		t.Errorf("With() fields lost, got %v", entries[1].ContextMap())
	}
}

func TestWrapZapLogger_LifecycleIsInert(t *testing.T) {
	// 输出不归本包管理，Sync/Rotate/Close 都不应报错，Close 也不该真的关掉别人的输出
	log := WrapZapLogger(zap.New(discardCore(zapcore.DebugLevel)))

	if err := log.Sync(); err != nil {
		t.Errorf("Sync() error = %v", err)
	}
	if err := log.Rotate(); err != nil {
		t.Errorf("Rotate() error = %v", err)
	}
	if err := log.Close(); err != nil {
		t.Errorf("Close() error = %v", err)
	}
	// Close 只是 Sync，重复调用安全，且之后仍可继续写
	if err := log.Close(); err != nil {
		t.Errorf("second Close() error = %v", err)
	}
	log.Info("still usable after Close")
}

func TestWrapZapLogger_IsNotLevelController(t *testing.T) {
	// 级别由被包装 zap.Logger 自己的 core 决定，本包无从代为调整，
	// 因此不能实现 LevelController —— 否则 SetLevel 会静默失效。
	log := WrapZapLogger(zap.New(discardCore(zapcore.DebugLevel)))

	if _, ok := log.(LevelController); ok {
		t.Errorf("WrapZapLogger result must not implement LevelController")
	}
}
