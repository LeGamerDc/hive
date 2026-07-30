package logger

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

// newFileLogger 构建一个只写临时目录的 logger，并返回读取该日志文件内容的闭包。
// 读取前会先 Sync，保证 BufferedWriteSyncer 中的内容已经落盘。
func newFileLogger(t *testing.T, tune func(*Builder)) (Logger, func() string) {
	t.Helper()

	dir := t.TempDir()
	b := NewBuilder().Level(zapcore.DebugLevel).JSON().FileOutput(dir, "test")
	if tune != nil {
		tune(b)
	}
	log, err := b.Build()
	if err != nil {
		t.Fatalf("Build() error = %v", err)
	}
	t.Cleanup(func() { _ = log.Close() })

	return log, func() string {
		t.Helper()
		if err := log.Sync(); err != nil {
			t.Fatalf("Sync() error = %v", err)
		}
		return readLogFile(t, dir, "test")
	}
}

// readLogFile 读取 dir/name.log 的全部内容。
func readLogFile(t *testing.T, dir, name string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, name+".log"))
	if err != nil {
		t.Fatalf("ReadFile(%s/%s.log) error = %v", dir, name, err)
	}
	return string(data)
}

// newObserved 返回一个把日志记到内存的 Logger 及其观测句柄，便于断言条目与字段。
// 注意它返回的是 wrappedLogger：适合断言「谁收到了日志」，不适合断言本包自己的
// 字段合并与派生语义——那些走 zap 的实现，见 newObservedImpl。
func newObserved(lvl zapcore.Level) (Logger, *observer.ObservedLogs) {
	core, logs := observer.New(lvl)
	return WrapZapLogger(zap.New(core)), logs
}

// newObservedImpl 返回一个由 observer core 驱动的 loggerImpl。
//
// Builder 只能产出 file/console 输出，没法直接接到 observer 上，因此这里在包内
// 直接构造，以便断言 loggerImpl 自己的 With 派生语义与字段顺序。
func newObservedImpl(lvl zapcore.Level) (Logger, *observer.ObservedLogs) {
	core, logs := observer.New(lvl)
	return &loggerImpl{
		core:   zap.New(core),
		level:  zap.NewAtomicLevelAt(lvl),
		closed: &atomic.Bool{},
	}, logs
}

// withGlobal 在测试期间把全局 logger 换成 l，测试结束自动还原。
func withGlobal(t *testing.T, l Logger) {
	t.Helper()
	prev := globalLogger
	globalLogger = l
	t.Cleanup(func() { globalLogger = prev })
}

// withExitFunc 在测试期间替换 Fatal 的退出函数，记录被调用时的退出码。
// 返回的闭包报告是否调用过以及最后一次的退出码。
func withExitFunc(t *testing.T) func() (called bool, code int) {
	t.Helper()

	var (
		called bool
		code   int
	)
	prev := exitFunc
	exitFunc = func(c int) {
		called = true
		code = c
	}
	t.Cleanup(func() { exitFunc = prev })

	return func() (bool, int) { return called, code }
}

// captureStdio 在 fn 执行期间把 os.Stdout / os.Stderr 换成管道，返回各自捕获到的内容。
//
// 注意：logger 在构建 console 输出时就捕获了当时的 os.Stdout/os.Stderr，
// 因此被测 logger 必须在 fn 内部构建并使用。
func captureStdio(t *testing.T, fn func()) (stdout, stderr string) {
	t.Helper()

	outR, outW, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe() error = %v", err)
	}
	errR, errW, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe() error = %v", err)
	}

	origOut, origErr := os.Stdout, os.Stderr
	os.Stdout, os.Stderr = outW, errW
	defer func() { os.Stdout, os.Stderr = origOut, origErr }()

	// 并发读走管道：管道缓冲只有 64KB，写满会死锁
	var (
		wg             sync.WaitGroup
		outBuf, errBuf bytes.Buffer
	)
	wg.Add(2)
	go func() { defer wg.Done(); _, _ = io.Copy(&outBuf, outR) }()
	go func() { defer wg.Done(); _, _ = io.Copy(&errBuf, errR) }()

	fn()

	_ = outW.Close()
	_ = errW.Close()
	wg.Wait()
	_ = outR.Close()
	_ = errR.Close()

	return outBuf.String(), errBuf.String()
}

// countLines 统计非空行数量，即日志条目数。
func countLines(s string) int {
	n := 0
	for line := range strings.SplitSeq(s, "\n") {
		if strings.TrimSpace(line) != "" {
			n++
		}
	}
	return n
}

// discardCore 返回一个丢弃所有输出、但按 lvl 过滤的 core，用于不关心内容的场景。
func discardCore(lvl zapcore.Level) zapcore.Core {
	return zapcore.NewCore(
		zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig()),
		zapcore.AddSync(io.Discard),
		lvl,
	)
}
