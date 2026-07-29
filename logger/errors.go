package logger

import "errors"

// logger 构造期的 error 定义，均可用 errors.Is 判定。
var (
	// ErrEmptyPath 在 file 输出的 path 参数为空时返回。
	ErrEmptyPath = errors.New("logger: path cannot be empty")

	// ErrEmptyName 在 file 输出的 name 参数为空时返回。
	ErrEmptyName = errors.New("logger: name cannot be empty")

	// ErrNoOutput 在 Build 时未配置任何 output 则返回。
	ErrNoOutput = errors.New("logger: at least one output is required")
)
