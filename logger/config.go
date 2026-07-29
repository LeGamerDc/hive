package logger

import (
	"time"

	"go.uber.org/zap/zapcore"
)

// Config 是 logger 的完整配置（option 层）。
// 通常不直接构造，而是通过 NewBuilder() 的 fluent 方法逐项设置。
type Config struct {
	Level         zapcore.Level  // 全局最小日志级别（可运行时调整）
	Encoding      Encoding       // 输出格式：json / console / plain
	Outputs       []OutputConfig // 输出目标，至少一个
	FatalBehavior FatalBehavior  // Fatal 行为
	Development   bool           // Development 模式（更详细的错误信息）
	CallerSkip    int            // caller skip 数量，见 Builder.CallerSkip
	AddCaller     bool           // 是否记录 caller（文件名与行号）

	TimeLayout string // 自定义时间格式，空则用 ISO8601

	// StacktraceLevel 指定从哪个级别开始自动附加 stacktrace。
	// nil 表示不自动附加（仅在显式 zap.Stack 时出现）。默认 ErrorLevel。
	StacktraceLevel *zapcore.Level

	// EncoderConfigHooks 在 encoder 配置构建完成后按顺序调用，可定制字段名、
	// 时间/级别编码、NewReflectedEncoder 等。钩子晚于 TimeLayout 应用，可以覆盖它。
	EncoderConfigHooks []func(*zapcore.EncoderConfig)
}

// Encoding 表示输出格式。
type Encoding int

const (
	// JSONEncoding 以 JSON 格式输出，适用于日志采集系统。
	JSONEncoding Encoding = iota
	// ConsoleEncoding 以更易读的格式输出，非 Development 模式下级别带 ANSI 颜色，
	// 因此只适合写终端——写进文件会混入转义序列，那种场景用 PlainEncoding。
	ConsoleEncoding
	// PlainEncoding 与 ConsoleEncoding 同样是易读的文本格式，但不带颜色。
	PlainEncoding
)

// FatalBehavior 定义调用 Fatal 时、日志 flush 之后的行为。
type FatalBehavior int

const (
	// FatalExit 记录并 flush 后调用 os.Exit(1)（生产默认）。
	FatalExit FatalBehavior = iota
	// FatalPanic 记录并 flush 后 panic（便于测试）。
	FatalPanic
	// FatalLog 仅记录并 flush，不 exit 也不 panic。
	FatalLog
)

// OutputConfig 是单个输出目标的配置。
type OutputConfig struct {
	Type          OutputType           // 输出类型：file / console
	FileConfig    *FileConfig          // Type == FileOutputType 时生效
	ConsoleConfig *ConsoleConfig       // Type == ConsoleOutputType 时生效
	LevelEnabler  zapcore.LevelEnabler // 高级：直接替换全局 atomic level 的级别过滤器

	// LevelMin/LevelMax 为该输出设置级别范围 [LevelMin, LevelMax]（含端点），
	// 与全局 atomic level 组合生效（同时满足才写入），因此仍受运行时调级影响。
	// nil 表示该方向不限制；LevelEnabler 非 nil 时二者被忽略。
	LevelMin *zapcore.Level
	LevelMax *zapcore.Level
}

// OutputType 表示输出目标的类型。
type OutputType int

const (
	// FileOutputType 表示 file 输出。
	FileOutputType OutputType = iota
	// ConsoleOutputType 表示 console 输出。
	ConsoleOutputType
)

// file 输出轮转参数的默认值：FileConfig 中对应字段为 0 时按这些值补齐。
const (
	defaultMaxSizeMB  = 100 // 单文件最大 MB
	defaultMaxAgeDays = 60  // 最多保留天数
	defaultMaxBackups = 30  // 最多保留备份数
)

// FileConfig 配置 file 输出与轮转参数。
type FileConfig struct {
	Path          string        // 目录路径（不存在则创建）
	Name          string        // 文件名前缀，实际文件为 {Name}.log
	MaxSize       int           // 单文件最大大小（MB，默认 100）
	MaxAge        int           // 最多保留天数（默认 60）
	MaxBackups    int           // 最多保留备份数（默认 30）
	Compress      bool          // 是否压缩轮转后的文件
	FlushInterval time.Duration // 缓冲 flush 间隔（默认 1s）
	RotateOnClose bool          // Close() 时是否先触发一次轮转
}

// DefaultFileConfig 返回默认 file 输出配置（Path/Name 需自行填写）。
func DefaultFileConfig() FileConfig {
	return FileConfig{
		MaxSize:       defaultMaxSizeMB,
		MaxAge:        defaultMaxAgeDays,
		MaxBackups:    defaultMaxBackups,
		Compress:      false,
		FlushInterval: time.Second,
	}
}

// ConsoleConfig 配置 console 输出。
type ConsoleConfig struct {
	Stderr bool // true：写 stderr，false：写 stdout
}

// DefaultConfig 返回默认 logger 配置：Info 级别、JSON 编码、带 caller、Error 起附加 stacktrace。
// 默认没有任何 output，直接 Build 会返回 ErrNoOutput。
func DefaultConfig() Config {
	stacktraceLevel := zapcore.ErrorLevel
	return Config{
		Level:           zapcore.InfoLevel,
		Encoding:        JSONEncoding,
		Outputs:         nil,
		FatalBehavior:   FatalExit,
		Development:     false,
		CallerSkip:      defaultCallerSkip,
		AddCaller:       true,
		StacktraceLevel: &stacktraceLevel,
	}
}
