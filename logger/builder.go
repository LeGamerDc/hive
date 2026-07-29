package logger

import (
	"fmt"
	"os"
	"sync/atomic"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// defaultCallerSkip 是默认的 caller skip 层数。
//
// 取 2 是为了适配包级入口：user → logger.Info（global.go）→ loggerImpl.Info → zap，
// 中间隔了 2 层，caller 才会指向业务代码。CtxInfo 等 context 入口层数相同。
// 若直接持有 Logger 实例调用 l.Info()，只隔 1 层，请用 Builder.CallerSkip(1) 修正。
const defaultCallerSkip = 2

// NewBuilder 创建一个带默认配置（见 DefaultConfig）的 Builder。
func NewBuilder() *Builder {
	return NewBuilderFromConfig(DefaultConfig())
}

// NewBuilderFromConfig 用一份现成的 Config 创建 Builder，
// 便于从外部配置（如配置文件反序列化出的 Config）出发，再用 fluent 方法微调。
//
// cfg 按值拷贝、Outputs 切片也会复制一份，因此后续对 Builder 的修改不会影响调用方；
// 但 Outputs 中的 *FileConfig / *ConsoleConfig 仍是共享指针。
//
// 注意：Rotation()/RotateOnClose()/OutputLevelRange() 只作用于「通过本 Builder 追加」
// 的 output，不会回头修改 cfg 里已有的条目。
func NewBuilderFromConfig(cfg Config) *Builder {
	if len(cfg.Outputs) > 0 {
		outputs := make([]OutputConfig, len(cfg.Outputs))
		copy(outputs, cfg.Outputs)
		cfg.Outputs = outputs
	}
	return &Builder{
		config:             cfg,
		pendingOutputIndex: -1,
	}
}

// Builder 提供 fluent API，用于配置并构建 Logger。
type Builder struct {
	config            Config
	pendingFileConfig *FileConfig // 最近一次 FileOutput 的配置，供 Rotation()/RotateOnClose() 续配
	// pendingOutputIndex 记录最近一次添加的 output 在 config.Outputs 中的下标，
	// 供 OutputLevelRange() 对其设置级别范围。-1 表示尚无 output。
	pendingOutputIndex int
}

// Level 设置全局最小日志级别，低于该级别的日志被丢弃。
//
// 该级别在 Build() 时装入一个 zap.AtomicLevel，运行时可通过 LevelController 调整；
// 单个输出的级别区间用 OutputLevelRange() 设置，二者是「与」的关系。
func (b *Builder) Level(l zapcore.Level) *Builder {
	b.config.Level = l
	return b
}

// JSON 设置 JSON 编码格式（适用于日志采集系统）。
func (b *Builder) JSON() *Builder {
	b.config.Encoding = JSONEncoding
	return b
}

// ConsoleFormat 设置 console 编码格式（更易读，非 Development 模式下级别带颜色）。
// 带 ANSI 颜色，只适合写终端；写文件请用 Plain()。
func (b *Builder) ConsoleFormat() *Builder {
	b.config.Encoding = ConsoleEncoding
	return b
}

// Plain 设置 plain 编码格式：与 console 相同的易读文本，但不带颜色。
func (b *Builder) Plain() *Builder {
	b.config.Encoding = PlainEncoding
	return b
}

// FileOutput 添加一个文件输出目标，使用默认轮转参数（见 DefaultFileConfig）。
// path 为目录（不存在则创建），name 为文件名前缀（实际文件 {name}.log）。
func (b *Builder) FileOutput(path, name string) *Builder {
	cfg := DefaultFileConfig()
	cfg.Path = path
	cfg.Name = name

	b.pendingFileConfig = &cfg
	b.config.Outputs = append(b.config.Outputs, OutputConfig{
		Type:       FileOutputType,
		FileConfig: &cfg,
	})
	b.pendingOutputIndex = len(b.config.Outputs) - 1

	return b
}

// Rotation 配置最近一次 FileOutput 的轮转参数，必须紧跟在 FileOutput() 之后调用。
//
// 参数：maxSize 单文件最大 MB；maxAge 最多保留天数；maxBackups 最多保留备份数；
// compress 是否压缩轮转后的文件。前三个参数传 0（或负数）表示「用默认值」而不是「不限制」
// ——分别补成 100MB / 60 天 / 30 份，因为 lumberjack 对这些零值的语义是永久保留，
// 直接透传容易把磁盘写满。
//
// 没有待配置的 FileOutput 时（未调用过 FileOutput，或中间插入了 ConsoleOutput /
// AddFileOutput）本次调用被安静忽略。
func (b *Builder) Rotation(maxSize, maxAge, maxBackups int, compress bool) *Builder {
	if b.pendingFileConfig == nil {
		return b
	}

	b.pendingFileConfig.MaxSize = maxSize
	b.pendingFileConfig.MaxAge = maxAge
	b.pendingFileConfig.MaxBackups = maxBackups
	b.pendingFileConfig.Compress = compress

	return b
}

// RotateOnClose 配置最近一次 FileOutput 在 Close() 时是否先触发一次轮转，
// 适合「每次进程退出都留下一个完整归档文件」的场景。
// 必须紧跟在 FileOutput() 或 Rotation() 之后调用，否则被安静忽略。
func (b *Builder) RotateOnClose(enabled bool) *Builder {
	if b.pendingFileConfig == nil {
		return b
	}

	b.pendingFileConfig.RotateOnClose = enabled

	return b
}

// ConsoleOutput 添加一个 console 输出目标，stderr 为 true 时写 stderr，否则写 stdout。
//
// console 输出不带缓冲（实时性优先），也不受 Rotate()/Close() 管理。调用后「待配置的
// FileOutput」状态被清空，其后的 Rotation() 不会回头修改前面的 file 输出。
func (b *Builder) ConsoleOutput(stderr bool) *Builder {
	b.config.Outputs = append(b.config.Outputs, OutputConfig{
		Type:          ConsoleOutputType,
		ConsoleConfig: &ConsoleConfig{Stderr: stderr},
	})
	b.pendingOutputIndex = len(b.config.Outputs) - 1

	// 清理 pending file config：Rotation 只适用于 file 输出
	b.pendingFileConfig = nil
	return b
}

// AddFileOutput 添加一个自定义 file 输出配置，适合参数已经在 FileConfig 里给全的场景
// （例如从配置文件反序列化得到）。
//
// 与 FileOutput() 的区别：本方法不接受后续的 Rotation()/RotateOnClose()（参数已在 cfg 中），
// 调用后「待配置的 FileOutput」状态被清空。cfg 中为 0 的轮转字段仍按默认值补齐，
// 见 DefaultFileConfig。
func (b *Builder) AddFileOutput(cfg FileConfig) *Builder {
	b.config.Outputs = append(b.config.Outputs, OutputConfig{
		Type:       FileOutputType,
		FileConfig: &cfg,
	})
	b.pendingOutputIndex = len(b.config.Outputs) - 1

	// 由 AddFileOutput 追加的配置不接受后续 Rotation()（参数已在 cfg 中给全）
	b.pendingFileConfig = nil
	return b
}

// OutputLevelRange 为最近一次添加的 output 设置级别范围 [minLevel, maxLevel]（含端点），
// 必须紧跟在某个 *Output() 之后调用。该范围与全局 atomic level 组合生效
// （同时满足才写入），因此该输出仍受运行时调级影响。
//
// 典型用法（普通日志走 stdout、错误日志走 stderr）：
//
//	b.ConsoleOutput(false).OutputLevelRange(zapcore.DebugLevel, zapcore.WarnLevel).
//	  ConsoleOutput(true).OutputLevelRange(zapcore.ErrorLevel, zapcore.FatalLevel)
func (b *Builder) OutputLevelRange(minLevel, maxLevel zapcore.Level) *Builder {
	if b.pendingOutputIndex < 0 || b.pendingOutputIndex >= len(b.config.Outputs) {
		return b
	}
	minLv, maxLv := minLevel, maxLevel
	b.config.Outputs[b.pendingOutputIndex].LevelMin = &minLv
	b.config.Outputs[b.pendingOutputIndex].LevelMax = &maxLv
	return b
}

// CustomizeEncoder 注册一个 encoder 配置钩子，在 encoder 配置构建完成后调用，
// 可用于定制字段名、时间/级别编码、反射字段的序列化实现等。
// 多次调用按顺序叠加，且晚于 TimeLayout 应用，因此可以覆盖它。nil 钩子被忽略。
//
// 示例：
//
//	b.CustomizeEncoder(func(c *zapcore.EncoderConfig) { c.LevelKey = "lv" })
//	b.CustomizeEncoder(func(c *zapcore.EncoderConfig) { c.NewReflectedEncoder = myEncoder })
func (b *Builder) CustomizeEncoder(fn func(*zapcore.EncoderConfig)) *Builder {
	if fn != nil {
		b.config.EncoderConfigHooks = append(b.config.EncoderConfigHooks, fn)
	}
	return b
}

// FatalBehavior 设置调用 Fatal 并 flush 之后的行为：
// FatalExit（默认，os.Exit(1)）、FatalPanic（便于测试断言）、FatalLog（仅记录后返回）。
// 无论哪种，Fatal 都保证先把日志 flush 落盘。
func (b *Builder) FatalBehavior(behavior FatalBehavior) *Builder {
	b.config.FatalBehavior = behavior
	return b
}

// Development 启用开发模式（错误信息更详细）。
func (b *Builder) Development() *Builder {
	b.config.Development = true
	return b
}

// CallerSkip 设置记录 caller 时跳过的栈帧数，默认 defaultCallerSkip（2）。
// 通过包级 logger.Info()/logger.CtxInfo() 调用时用默认值；
// 直接持有实例调用 l.Info() 时应设为 1；自己再包一层则相应加 1。
func (b *Builder) CallerSkip(skip int) *Builder {
	b.config.CallerSkip = skip
	return b
}

// DisableCaller 不记录 caller 信息（文件名与行号），可省掉每条日志一次 runtime.Caller。
func (b *Builder) DisableCaller() *Builder {
	b.config.AddCaller = false
	return b
}

// DisableStacktrace 关闭自动 stacktrace（仅显式 zap.Stack 时才有）。
func (b *Builder) DisableStacktrace() *Builder {
	b.config.StacktraceLevel = nil
	return b
}

// StacktraceLevel 设置从哪个级别开始自动附加 stacktrace（默认 ErrorLevel）。
func (b *Builder) StacktraceLevel(l zapcore.Level) *Builder {
	lv := l
	b.config.StacktraceLevel = &lv
	return b
}

// TimeLayout 设置自定义时间布局，例如 "2006-01-02 15:04:05.000"。
func (b *Builder) TimeLayout(layout string) *Builder {
	b.config.TimeLayout = layout
	return b
}

// Build 根据当前配置构建 Logger，可重复调用（每次产出一组独立的输出）。
//
// 未配置任何 output 时返回 ErrNoOutput；file 输出的 Path/Name 为空时返回
// ErrEmptyPath / ErrEmptyName；创建目录或文件失败时返回包装后的 error。
// 返回错误时，本次已经建成的输出会被逐个关闭，不会泄漏文件句柄与 flush goroutine。
func (b *Builder) Build() (Logger, error) {
	if len(b.config.Outputs) == 0 {
		return nil, ErrNoOutput
	}

	encoder := b.createEncoder()
	atomicLevel := zap.NewAtomicLevelAt(b.config.Level)

	cores := make([]zapcore.Core, 0, len(b.config.Outputs))
	var outputs []closableSyncer // 受 loggerImpl 生命周期管理的输出（Rotate/Close）

	for _, outputCfg := range b.config.Outputs {
		core, syncer, err := b.createCoreWithSyncer(encoder, outputCfg, atomicLevel)
		if err != nil {
			// 已建成的输出需要回收，否则文件句柄与 flush goroutine 会泄漏
			closeOutputs(outputs)
			return nil, err
		}
		cores = append(cores, core)
		if cs, ok := syncer.(closableSyncer); ok {
			outputs = append(outputs, cs)
		}
	}

	var core zapcore.Core
	if len(cores) == 1 {
		core = cores[0]
	} else {
		core = zapcore.NewTee(cores...)
	}

	return &loggerImpl{
		core:          zap.New(core, b.buildOptions()...),
		level:         atomicLevel,
		outputs:       outputs,
		fatalBehavior: b.config.FatalBehavior,
		closed:        &atomic.Bool{}, // 共享关闭状态，保证 Close 幂等
	}, nil
}

// closeOutputs 在 Build 中途失败时回收已经建成的输出。
func closeOutputs(outputs []closableSyncer) {
	for _, o := range outputs {
		_ = o.Close()
	}
}

// createEncoder 根据配置创建 encoder。
func (b *Builder) createEncoder() zapcore.Encoder {
	encoderConfig := b.createEncoderConfig()

	if b.config.Encoding == ConsoleEncoding || b.config.Encoding == PlainEncoding {
		// plain 与 console 共用 console encoder，区别仅在于级别是否着色
		return zapcore.NewConsoleEncoder(encoderConfig)
	}
	return zapcore.NewJSONEncoder(encoderConfig)
}

// createEncoderConfig 创建 encoder 配置。
func (b *Builder) createEncoderConfig() zapcore.EncoderConfig {
	var cfg zapcore.EncoderConfig
	if b.config.Development {
		cfg = zap.NewDevelopmentEncoderConfig()
	} else {
		cfg = zap.NewProductionEncoderConfig()
		cfg.EncodeTime = zapcore.ISO8601TimeEncoder

		if b.config.Encoding == ConsoleEncoding {
			cfg.EncodeLevel = zapcore.CapitalColorLevelEncoder
		}
	}

	if b.config.TimeLayout != "" {
		cfg.EncodeTime = zapcore.TimeEncoderOfLayout(b.config.TimeLayout)
	}

	// 最后应用自定义钩子，允许覆盖上面的内置设置
	for _, hook := range b.config.EncoderConfigHooks {
		if hook != nil {
			hook(&cfg)
		}
	}

	return cfg
}

// createCoreWithSyncer 为单个输出创建 zapcore.Core 及其底层 syncer。
func (b *Builder) createCoreWithSyncer(encoder zapcore.Encoder, outputCfg OutputConfig,
	level zapcore.LevelEnabler,
) (zapcore.Core, zapcore.WriteSyncer, error) {
	var (
		syncer zapcore.WriteSyncer
		err    error
	)

	switch outputCfg.Type {
	case FileOutputType:
		syncer, err = createFileSyncer(outputCfg.FileConfig)
		if err != nil {
			return nil, nil, err
		}
	case ConsoleOutputType:
		syncer = createConsoleSyncer(outputCfg.ConsoleConfig)
	default:
		return nil, nil, fmt.Errorf("logger: unknown output type: %d", outputCfg.Type)
	}

	return zapcore.NewCore(encoder, syncer, outputLevelEnabler(outputCfg, level)), syncer, nil
}

// outputLevelEnabler 决定单个输出的级别过滤器：
//   - LevelEnabler 非 nil：高级用法，直接替换全局 atomic level；
//   - 否则若设置了 LevelMin/LevelMax：与全局 atomic level 组合（仍受运行时调级影响）；
//   - 否则：直接用全局 atomic level。
func outputLevelEnabler(outputCfg OutputConfig, global zapcore.LevelEnabler) zapcore.LevelEnabler {
	if outputCfg.LevelEnabler != nil {
		return outputCfg.LevelEnabler
	}
	if outputCfg.LevelMin == nil && outputCfg.LevelMax == nil {
		return global
	}

	minLevel, maxLevel := zapcore.DebugLevel, zapcore.FatalLevel
	if outputCfg.LevelMin != nil {
		minLevel = *outputCfg.LevelMin
	}
	if outputCfg.LevelMax != nil {
		maxLevel = *outputCfg.LevelMax
	}
	return zap.LevelEnablerFunc(func(l zapcore.Level) bool {
		return global.Enabled(l) && l >= minLevel && l <= maxLevel
	})
}

// createFileSyncer 为 file 输出创建带缓冲的 WriteSyncer。
func createFileSyncer(cfg *FileConfig) (zapcore.WriteSyncer, error) {
	if cfg == nil {
		return nil, ErrEmptyPath
	}

	output, err := newFileOutput(cfg)
	if err != nil {
		return nil, err
	}

	flushInterval := cfg.FlushInterval
	if flushInterval <= 0 {
		flushInterval = time.Second
	}

	return &bufferedFileSyncer{
		bws: &zapcore.BufferedWriteSyncer{
			WS:            zapcore.AddSync(output),
			FlushInterval: flushInterval,
		},
		file: output,
	}, nil
}

// createConsoleSyncer 为 console 输出创建 WriteSyncer。
// stdout/stderr 直写不加缓冲：console 主要用于调试，实时性优先于吞吐。
func createConsoleSyncer(cfg *ConsoleConfig) zapcore.WriteSyncer {
	if cfg != nil && cfg.Stderr {
		return consoleSyncer{ws: zapcore.Lock(os.Stderr)}
	}
	return consoleSyncer{ws: zapcore.Lock(os.Stdout)}
}

// buildOptions 创建 zap logger options。
func (b *Builder) buildOptions() []zap.Option {
	opts := make([]zap.Option, 0, 4)

	if b.config.AddCaller {
		opts = append(opts, zap.AddCaller())
		if b.config.CallerSkip > 0 {
			opts = append(opts, zap.AddCallerSkip(b.config.CallerSkip))
		}
	}

	if b.config.Development {
		opts = append(opts, zap.Development())
	}

	// 自动 stacktrace：仅当配置了 StacktraceLevel 时添加（nil = 关闭）
	if b.config.StacktraceLevel != nil {
		opts = append(opts, zap.AddStacktrace(*b.config.StacktraceLevel))
	}

	// Fatal 行为统一交由 loggerImpl.Fatal 处理：用 continueAfterFatal 钩子让 zap
	// 写入 Fatal 条目后“继续执行”（不在 core.Fatal 内退出/panic），
	// 这样 loggerImpl.Fatal 才能先 Sync flush 缓冲，再按 FatalBehavior 退出/panic/继续。
	//
	// 注意：不能用内置 zapcore.WriteThenNoop —— zap 的 terminalHookOverride 会把它
	// （零值）当作“未设置”而回退到 WriteThenFatal（直接 os.Exit），无法表达“写入后继续”。
	opts = append(opts, zap.WithFatalHook(continueAfterFatal{}))

	return opts
}

// continueAfterFatal 是一个 zapcore.CheckWriteHook，写入 Fatal 条目后继续执行
// （既不退出也不 panic），把控制权交回 loggerImpl.Fatal。
type continueAfterFatal struct{}

// OnWrite 实现 zapcore.CheckWriteHook：什么都不做，让控制权返回调用方。
func (continueAfterFatal) OnWrite(*zapcore.CheckedEntry, []zapcore.Field) {}
