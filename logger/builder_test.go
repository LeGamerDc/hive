package logger

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

func TestBuilder_NoOutput(t *testing.T) {
	_, err := NewBuilder().Build()
	if !errors.Is(err, ErrNoOutput) {
		t.Errorf("Build() without outputs = %v, want ErrNoOutput", err)
	}
}

func TestBuilder_FileOutput_EmptyPathOrName(t *testing.T) {
	tests := []struct {
		name string
		cfg  FileConfig
		want error
	}{
		{"empty path", FileConfig{Name: "app"}, ErrEmptyPath},
		{"empty name", FileConfig{Path: t.TempDir()}, ErrEmptyName},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewBuilder().AddFileOutput(tt.cfg).Build()
			if !errors.Is(err, tt.want) {
				t.Errorf("Build() = %v, want %v", err, tt.want)
			}
		})
	}
}

func TestBuilder_Encodings(t *testing.T) {
	tests := []struct {
		name   string
		tune   func(*Builder)
		isJSON bool
	}{
		{"json", func(b *Builder) { b.JSON() }, true},
		{"console", func(b *Builder) { b.ConsoleFormat() }, false},
		{"plain", func(b *Builder) { b.Plain() }, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			log, read := newFileLogger(t, tt.tune)
			log.Info("hello", zap.String("k", "v"))

			out := read()
			gotJSON := strings.HasPrefix(strings.TrimSpace(out), "{")
			if gotJSON != tt.isJSON {
				t.Errorf("encoding %s: json=%v, want %v; output:\n%s", tt.name, gotJSON, tt.isJSON, out)
			}
			if !strings.Contains(out, "hello") {
				t.Errorf("message missing from output:\n%s", out)
			}
		})
	}
}

func TestBuilder_OutputLevelRange(t *testing.T) {
	dir := t.TempDir()
	stdCfg := DefaultFileConfig()
	stdCfg.Path, stdCfg.Name = dir, "std"
	errCfg := DefaultFileConfig()
	errCfg.Path, errCfg.Name = dir, "err"

	log, err := NewBuilder().
		Level(zapcore.DebugLevel).
		JSON().
		AddFileOutput(stdCfg).OutputLevelRange(zapcore.DebugLevel, zapcore.WarnLevel).
		AddFileOutput(errCfg).OutputLevelRange(zapcore.ErrorLevel, zapcore.FatalLevel).
		Build()
	if err != nil {
		t.Fatalf("Build() error = %v", err)
	}
	t.Cleanup(func() { _ = log.Close() })

	log.Info("to std")
	log.Warn("also std")
	log.Error("to err")
	if err := log.Sync(); err != nil {
		t.Fatalf("Sync() error = %v", err)
	}

	std := readLogFile(t, dir, "std")
	errOut := readLogFile(t, dir, "err")

	if !strings.Contains(std, "to std") || !strings.Contains(std, "also std") {
		t.Errorf("std output missing debug..warn entries:\n%s", std)
	}
	if strings.Contains(std, "to err") {
		t.Errorf("std output must not contain error entry:\n%s", std)
	}
	if !strings.Contains(errOut, "to err") {
		t.Errorf("err output missing error entry:\n%s", errOut)
	}
	if strings.Contains(errOut, "to std") {
		t.Errorf("err output must not contain info entry:\n%s", errOut)
	}
}

func TestBuilder_OutputLevelRange_StillHonorsGlobalLevel(t *testing.T) {
	// 范围过滤与全局 level 是「与」关系：全局调到 Error 后，[Debug,Warn] 的输出应静默
	log, read := newFileLogger(t, func(b *Builder) {
		b.Level(zapcore.DebugLevel).OutputLevelRange(zapcore.DebugLevel, zapcore.WarnLevel)
	})

	log.Info("visible")
	log.(LevelController).AtomicLevel().SetLevel(zapcore.ErrorLevel)
	log.Info("hidden")

	out := read()
	if !strings.Contains(out, "visible") {
		t.Errorf("entry before SetLevel should be kept:\n%s", out)
	}
	if strings.Contains(out, "hidden") {
		t.Errorf("range-limited output must still respect the global level:\n%s", out)
	}
}

func TestBuilder_OutputLevelRange_WithoutPendingOutputIsIgnored(t *testing.T) {
	// 没有 output 时调用应安静地忽略，而不是 panic
	b := NewBuilder().OutputLevelRange(zapcore.ErrorLevel, zapcore.FatalLevel)
	if _, err := b.Build(); !errors.Is(err, ErrNoOutput) {
		t.Errorf("Build() = %v, want ErrNoOutput", err)
	}
}

func TestBuilder_Rotation_WithoutPendingFileIsIgnored(t *testing.T) {
	// Rotation/RotateOnClose 只对紧邻的 FileOutput() 生效，其它情况忽略
	_, _ = captureStdio(t, func() {
		log, err := NewBuilder().
			ConsoleOutput(false).
			Rotation(1, 1, 1, true).
			RotateOnClose(true).
			Build()
		if err != nil {
			t.Errorf("Build() error = %v", err)
			return
		}
		_ = log.Close()
	})
}

func TestBuilder_Rotation_AppliesToPendingFile(t *testing.T) {
	b := NewBuilder().FileOutput(t.TempDir(), "app").Rotation(7, 3, 2, true).RotateOnClose(true)

	cfg := b.config.Outputs[0].FileConfig
	if cfg.MaxSize != 7 || cfg.MaxAge != 3 || cfg.MaxBackups != 2 || !cfg.Compress {
		t.Errorf("rotation config = %+v, want MaxSize=7 MaxAge=3 MaxBackups=2 Compress=true", *cfg)
	}
	if !cfg.RotateOnClose {
		t.Errorf("RotateOnClose(true) not applied")
	}
}

func TestBuilder_ConsoleOutputResetsPendingFile(t *testing.T) {
	// ConsoleOutput 之后的 Rotation 不应回头改动前面的 FileOutput
	b := NewBuilder().
		FileOutput(t.TempDir(), "app").
		ConsoleOutput(false).
		Rotation(1, 1, 1, true)

	if got := b.config.Outputs[0].FileConfig.MaxSize; got != defaultMaxSizeMB {
		t.Errorf("file MaxSize = %d, want untouched default %d", got, defaultMaxSizeMB)
	}
}

func TestBuilder_DisableCaller(t *testing.T) {
	log, read := newFileLogger(t, func(b *Builder) { b.DisableCaller() })
	log.Info("no caller")

	if out := read(); strings.Contains(out, `"caller"`) {
		t.Errorf("DisableCaller() should drop the caller field, got:\n%s", out)
	}
}

func TestBuilder_CallerSkip(t *testing.T) {
	// 直接持有实例调用 l.Info() 只隔 1 层，CallerSkip(1) 才能指回调用点
	log, read := newFileLogger(t, func(b *Builder) { b.CallerSkip(1) })
	log.Info("caller here")

	if out := read(); !strings.Contains(out, "builder_test.go") {
		t.Errorf("CallerSkip(1) should point at the call site, got:\n%s", out)
	}
}

func TestBuilder_StacktraceLevel(t *testing.T) {
	t.Run("default attaches at error", func(t *testing.T) {
		log, read := newFileLogger(t, nil)
		log.Info("no trace")
		log.Error("with trace")

		out := read()
		if !strings.Contains(out, "stacktrace") {
			t.Errorf("error entry should carry a stacktrace, got:\n%s", out)
		}
	})

	t.Run("disabled", func(t *testing.T) {
		log, read := newFileLogger(t, func(b *Builder) { b.DisableStacktrace() })
		log.Error("no trace")

		if out := read(); strings.Contains(out, "stacktrace") {
			t.Errorf("DisableStacktrace() should suppress stacktrace, got:\n%s", out)
		}
	})

	t.Run("custom level", func(t *testing.T) {
		log, read := newFileLogger(t, func(b *Builder) { b.StacktraceLevel(zapcore.WarnLevel) })
		log.Warn("warn trace")

		if out := read(); !strings.Contains(out, "stacktrace") {
			t.Errorf("StacktraceLevel(Warn) should attach at warn, got:\n%s", out)
		}
	})
}

func TestBuilder_TimeLayout(t *testing.T) {
	log, read := newFileLogger(t, func(b *Builder) { b.TimeLayout("2006") })
	log.Info("year only")

	want := time.Now().Format("2006")
	if out := read(); !strings.Contains(out, `"ts":"`+want+`"`) {
		t.Errorf("TimeLayout not applied, want ts=%q, got:\n%s", want, out)
	}
}

func TestBuilder_CustomizeEncoder(t *testing.T) {
	log, read := newFileLogger(t, func(b *Builder) {
		b.CustomizeEncoder(func(c *zapcore.EncoderConfig) { c.LevelKey = "lv" })
		b.CustomizeEncoder(func(c *zapcore.EncoderConfig) { c.MessageKey = "message" })
		b.CustomizeEncoder(nil) // nil 钩子应被忽略
	})
	log.Info("hooked")

	out := read()
	if !strings.Contains(out, `"lv":`) || !strings.Contains(out, `"message":"hooked"`) {
		t.Errorf("encoder hooks not applied in order, got:\n%s", out)
	}
}

func TestBuilder_CustomizeEncoder_OverridesTimeLayout(t *testing.T) {
	// 钩子晚于 TimeLayout 应用，因此可以覆盖它
	log, read := newFileLogger(t, func(b *Builder) {
		b.TimeLayout("2006").
			CustomizeEncoder(func(c *zapcore.EncoderConfig) { c.TimeKey = "" })
	})
	log.Info("no ts")

	if out := read(); strings.Contains(out, `"ts"`) {
		t.Errorf("hook should be able to override TimeLayout settings, got:\n%s", out)
	}
}

// markerReflectedEncoder 把任意反射对象编码成固定字符串，便于断言自定义 encoder 生效。
type markerReflectedEncoder struct{ w io.Writer }

func (m markerReflectedEncoder) Encode(any) error {
	_, err := m.w.Write([]byte(`"CUSTOM_REFLECT"`))
	return err
}

func TestBuilder_CustomizeEncoder_ReplacesReflectedEncoder(t *testing.T) {
	// 反射字段的序列化实现没有专门的 Builder 方法，走 CustomizeEncoder 即可
	log, read := newFileLogger(t, func(b *Builder) {
		b.CustomizeEncoder(func(c *zapcore.EncoderConfig) {
			c.NewReflectedEncoder = func(w io.Writer) zapcore.ReflectedEncoder {
				return markerReflectedEncoder{w: w}
			}
		})
	})
	log.Info("reflect", zap.Reflect("payload", map[string]int{"a": 1}))

	if out := read(); !strings.Contains(out, "CUSTOM_REFLECT") {
		t.Errorf("custom reflected encoder not used, got:\n%s", out)
	}
}

func TestBuilder_Development(t *testing.T) {
	log, read := newFileLogger(t, func(b *Builder) { b.Development() })
	log.Info("dev mode")

	// development encoder config 用大写级别
	if out := read(); !strings.Contains(out, "INFO") {
		t.Errorf("Development() should use capital level encoder, got:\n%s", out)
	}
}

func TestBuilder_MultipleOutputsTee(t *testing.T) {
	dir := t.TempDir()
	aCfg, bCfg := DefaultFileConfig(), DefaultFileConfig()
	aCfg.Path, aCfg.Name = dir, "a"
	bCfg.Path, bCfg.Name = dir, "b"

	log, err := NewBuilder().JSON().AddFileOutput(aCfg).AddFileOutput(bCfg).Build()
	if err != nil {
		t.Fatalf("Build() error = %v", err)
	}
	t.Cleanup(func() { _ = log.Close() })

	log.Info("broadcast")
	if err := log.Sync(); err != nil {
		t.Fatalf("Sync() error = %v", err)
	}

	for _, name := range []string{"a", "b"} {
		if out := readLogFile(t, dir, name); !strings.Contains(out, "broadcast") {
			t.Errorf("%s.log missing entry:\n%s", name, out)
		}
	}
}

func TestBuilder_BuildFailureReleasesOpenedOutputs(t *testing.T) {
	dir := t.TempDir()
	// RotateOnClose 让回收动作留下可观测的痕迹：只有真的 Close 过，
	// lumberjack 才会 openNew 出 ok.log。
	okCfg := DefaultFileConfig()
	okCfg.Path, okCfg.Name, okCfg.RotateOnClose = dir, "ok", true

	// 第二个 output 非法：Build 必须报错，且已建成的第一个 output 要被回收，
	// 否则文件句柄和 flush goroutine 会泄漏。
	_, err := NewBuilder().
		AddFileOutput(okCfg).
		AddFileOutput(FileConfig{Path: dir}). // 缺 Name
		Build()
	if !errors.Is(err, ErrEmptyName) {
		t.Fatalf("Build() = %v, want ErrEmptyName", err)
	}
	if _, statErr := os.Stat(filepath.Join(dir, "ok.log")); statErr != nil {
		t.Errorf("first output was not closed during Build cleanup: %v", statErr)
	}
}

func TestBuilder_UnknownOutputType(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Outputs = []OutputConfig{{Type: OutputType(99)}}

	if _, err := NewBuilderFromConfig(cfg).Build(); err == nil {
		t.Errorf("Build() with unknown output type should fail")
	}
}

func TestNewBuilderFromConfig(t *testing.T) {
	dir := t.TempDir()
	fc := DefaultFileConfig()
	fc.Path, fc.Name = dir, "cfg"

	cfg := DefaultConfig()
	cfg.Level = zapcore.DebugLevel
	cfg.Outputs = []OutputConfig{{Type: FileOutputType, FileConfig: &fc}}

	log, err := NewBuilderFromConfig(cfg).Build()
	if err != nil {
		t.Fatalf("Build() error = %v", err)
	}
	t.Cleanup(func() { _ = log.Close() })

	log.Debug("from config")
	if err := log.Sync(); err != nil {
		t.Fatalf("Sync() error = %v", err)
	}
	if out := readLogFile(t, dir, "cfg"); !strings.Contains(out, "from config") {
		t.Errorf("config-driven logger did not write entry:\n%s", out)
	}
}

func TestNewBuilderFromConfig_DoesNotAliasCallerOutputs(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Outputs = make([]OutputConfig, 1, 4) // 预留容量，天真的 append 会写进调用方数组
	cfg.Outputs[0] = OutputConfig{Type: ConsoleOutputType, ConsoleConfig: &ConsoleConfig{}}

	b := NewBuilderFromConfig(cfg).ConsoleOutput(true)

	if len(cfg.Outputs) != 1 {
		t.Errorf("caller's Outputs was mutated, len = %d, want 1", len(cfg.Outputs))
	}
	if len(b.config.Outputs) != 2 {
		t.Errorf("builder Outputs len = %d, want 2", len(b.config.Outputs))
	}
}

func TestBuilder_OutputLevelEnabler(t *testing.T) {
	dir := t.TempDir()
	fc := DefaultFileConfig()
	fc.Path, fc.Name = dir, "only-warn"

	cfg := DefaultConfig()
	cfg.Level = zapcore.DebugLevel
	cfg.Outputs = []OutputConfig{{
		Type:         FileOutputType,
		FileConfig:   &fc,
		LevelEnabler: zap.LevelEnablerFunc(func(l zapcore.Level) bool { return l == zapcore.WarnLevel }),
	}}

	log, err := NewBuilderFromConfig(cfg).Build()
	if err != nil {
		t.Fatalf("Build() error = %v", err)
	}
	t.Cleanup(func() { _ = log.Close() })

	log.Info("dropped")
	log.Warn("kept")
	log.Error("dropped too")
	if err := log.Sync(); err != nil {
		t.Fatalf("Sync() error = %v", err)
	}

	out := readLogFile(t, dir, "only-warn")
	if !strings.Contains(out, "kept") {
		t.Errorf("custom LevelEnabler dropped the warn entry:\n%s", out)
	}
	if countLines(out) != 1 {
		t.Errorf("got %d entries, want exactly 1:\n%s", countLines(out), out)
	}
}

func TestBuilder_FlushIntervalFallback(t *testing.T) {
	// FlushInterval <= 0 时应回退到 1s，而不是把 BufferedWriteSyncer 配成无效值
	fc := DefaultFileConfig()
	fc.Path, fc.Name, fc.FlushInterval = t.TempDir(), "app", 0

	syncer, err := createFileSyncer(&fc)
	if err != nil {
		t.Fatalf("createFileSyncer() error = %v", err)
	}
	bfs, ok := syncer.(*bufferedFileSyncer)
	if !ok {
		t.Fatalf("createFileSyncer() returned %T, want *bufferedFileSyncer", syncer)
	}
	t.Cleanup(func() { _ = bfs.Close() })

	if bfs.bws.FlushInterval != time.Second {
		t.Errorf("FlushInterval = %v, want 1s", bfs.bws.FlushInterval)
	}
}

func TestBuilder_DefaultConfig(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.Level != zapcore.InfoLevel {
		t.Errorf("zapcore.Level = %v, want Info", cfg.Level)
	}
	if cfg.Encoding != JSONEncoding {
		t.Errorf("Encoding = %v, want json", cfg.Encoding)
	}
	if cfg.FatalBehavior != FatalExit {
		t.Errorf("FatalBehavior = %v, want FatalExit", cfg.FatalBehavior)
	}
	if !cfg.AddCaller || cfg.CallerSkip != defaultCallerSkip {
		t.Errorf("AddCaller=%v CallerSkip=%d, want true/%d", cfg.AddCaller, cfg.CallerSkip, defaultCallerSkip)
	}
	if cfg.StacktraceLevel == nil || *cfg.StacktraceLevel != zapcore.ErrorLevel {
		t.Errorf("StacktraceLevel = %v, want Error", cfg.StacktraceLevel)
	}
	if len(cfg.Outputs) != 0 {
		t.Errorf("Outputs = %v, want empty", cfg.Outputs)
	}
}
