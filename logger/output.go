package logger

import (
	"fmt"
	"os"
	"path/filepath"

	"go.uber.org/zap/zapcore"
	lumberjack "gopkg.in/natefinch/lumberjack.v2"
)

// fileOutput 是带轮转能力的文件输出，底层由 lumberjack 负责按大小切割、清理与压缩。
type fileOutput struct {
	logger        *lumberjack.Logger
	rotateOnClose bool
}

// newFileOutput 按 FileConfig 创建文件输出，目录不存在时自动创建。
func newFileOutput(cfg *FileConfig) (*fileOutput, error) {
	if cfg.Path == "" {
		return nil, ErrEmptyPath
	}
	if cfg.Name == "" {
		return nil, ErrEmptyName
	}
	if err := os.MkdirAll(cfg.Path, 0o755); err != nil { //nolint:gosec
		return nil, fmt.Errorf("logger: failed to create log directory: %w", err)
	}

	// 零值补默认：AddFileOutput 允许用户只填 Path/Name，而 lumberjack 对
	// MaxAge/MaxBackups 的零值语义是「永久保留」，直接透传容易把磁盘写满。
	maxSize, maxAge, maxBackups := cfg.MaxSize, cfg.MaxAge, cfg.MaxBackups
	if maxSize <= 0 {
		maxSize = defaultMaxSizeMB
	}
	if maxAge <= 0 {
		maxAge = defaultMaxAgeDays
	}
	if maxBackups <= 0 {
		maxBackups = defaultMaxBackups
	}

	return &fileOutput{
		logger: &lumberjack.Logger{
			Filename:   filepath.Join(cfg.Path, cfg.Name+".log"),
			MaxSize:    maxSize,
			MaxAge:     maxAge,
			MaxBackups: maxBackups,
			Compress:   cfg.Compress,
			LocalTime:  true,
		},
		rotateOnClose: cfg.RotateOnClose,
	}, nil
}

// Write 实现 io.Writer。
func (f *fileOutput) Write(p []byte) (n int, err error) {
	return f.logger.Write(p)
}

// Rotate 手动触发一次日志轮转。
func (f *fileOutput) Rotate() error {
	return f.logger.Rotate()
}

// Close 关闭文件句柄；RotateOnClose 为 true 时先触发一次轮转。
func (f *fileOutput) Close() error {
	if f.rotateOnClose {
		// 忽略 rotate 错误，确保 Close 总能走到关闭文件这一步
		_ = f.logger.Rotate()
	}
	return f.logger.Close()
}

// consoleSyncer 直写 os.Stdout / os.Stderr。
//
// Sync 有意实现为 no-op：console 输出不带缓冲，本就没有需要 flush 的东西；
// 而 os.Stdout.Sync() 在终端或管道上会返回 EINVAL/ENOTTY，若透传出去会污染
// Logger.Sync()/Close() 的返回值，让 `defer log.Close()` 无端报错。
type consoleSyncer struct {
	ws zapcore.WriteSyncer // 已用 zapcore.Lock 包过，多 goroutine 写入不会交错
}

var _ zapcore.WriteSyncer = consoleSyncer{}

// Write 直接写入底层 stdout/stderr。
func (c consoleSyncer) Write(p []byte) (n int, err error) {
	return c.ws.Write(p)
}

// Sync 是 no-op，理由见类型注释。
func (c consoleSyncer) Sync() error {
	return nil
}

// bufferedFileSyncer 把 fileOutput 包在 zapcore.BufferedWriteSyncer 之后：
// 日志先聚在内存里、按 FlushInterval 周期性落盘，显著降低锁竞争与磁盘 I/O。
// 同时向 loggerImpl 暴露 Rotate/Close，使文件输出的生命周期受 Logger 管理。
type bufferedFileSyncer struct {
	bws  *zapcore.BufferedWriteSyncer
	file *fileOutput
}

var (
	_ zapcore.WriteSyncer = (*bufferedFileSyncer)(nil)
	_ closableSyncer      = (*bufferedFileSyncer)(nil)
)

// Write 写入缓冲。
func (s *bufferedFileSyncer) Write(p []byte) (n int, err error) {
	return s.bws.Write(p)
}

// Sync 把缓冲 flush 到文件。
func (s *bufferedFileSyncer) Sync() error {
	return s.bws.Sync()
}

// Rotate 触发底层文件轮转。
// 调用方（loggerImpl.Rotate）已先 Sync 过整条链路，因此这里不再重复 flush。
func (s *bufferedFileSyncer) Rotate() error {
	return s.file.Rotate()
}

// Close 先停止后台 flush goroutine（停止前会 flush），再关闭底层文件。
//
// BufferedWriteSyncer.Stop 自身幂等，但 fileOutput.Close 不幂等（会再次 RotateOnClose），
// 因此由 loggerImpl.Close 用 closed 状态保证整体只调用一次。
func (s *bufferedFileSyncer) Close() error {
	err := s.bws.Stop()
	if cerr := s.file.Close(); cerr != nil && err == nil {
		err = cerr
	}
	return err
}
