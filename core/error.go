package core

import (
	"errors"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// NewRetryableError creates an Unavailable error carrying the standard gRPC
// RetryInfo detail. Hive clients use the presence of this detail as the single
// retry marker; the error message is only descriptive and is not interpreted.
func NewRetryableError(message string) error {
	st, err := status.New(codes.Unavailable, message).WithDetails(&errdetails.RetryInfo{})
	if err != nil {
		// RetryInfo is a generated protobuf message, so marshaling it cannot fail.
		panic(err)
	}
	return st.Err()
}

// gRPC errors. Retryable errors use codes.Unavailable plus a RetryInfo detail;
// Unavailable alone is not a Hive retry marker.
var (
	// ErrWrongNode 请求到达了错误的节点
	ErrWrongNode = NewRetryableError("wrong node")

	// ErrObjectMoved 对象已迁移
	ErrObjectMoved = NewRetryableError("object moved")

	// ErrWrongFlag 分布式锁冲突
	ErrWrongFlag = NewRetryableError("wrong flag")

	// ErrRetry 临时错误，需要重试
	ErrRetry = NewRetryableError("retry")

	// ErrObjectBusy 对象队列满
	ErrObjectBusy = NewRetryableError("object busy")

	// ErrClosing Dispatcher 正在关闭
	ErrClosing = NewRetryableError("closing")

	// ErrObjectNotExist 对象不存在
	ErrObjectNotExist = status.Error(codes.NotFound, "object not exist")

	// ErrServerPanic 服务端 panic
	ErrServerPanic = status.Error(codes.Internal, "server panic")

	// ErrHalting Object 正在关闭
	ErrHalting = NewRetryableError("halting")

	// ErrCast Cast 方法的占位返回值
	// gRPC unary handler 不能返回 (nil, nil)，否则会尝试 proto.Marshal(nil) 导致错误
	// Cast 是 fire-and-forget，客户端应忽略此错误（不应重试）
	ErrCast = status.Error(codes.Unknown, "cast")

	// ErrNotStateful Object 不是 stateful 模式
	ErrNotStateful = status.Error(codes.Unimplemented, "not stateful")

	// ErrStreamUnimplemented stream connector 未实现
	ErrStreamUnimplemented = status.Error(codes.Unimplemented, "stream connector not implemented")
)

// 内部错误
var (
	// ErrWorkerManagerQuit WorkerManager 已退出
	ErrWorkerManagerQuit = errors.New("worker manager quit")

	// ErrRPCCallPanic RPC 调用 panic
	ErrRPCCallPanic = errors.New("rpc call panic")

	// ErrRPCCallTimeout RPC 调用超时
	// 使用 codes.DeadlineExceeded，使超时在 gRPC 线路上有明确语义，
	// 与不可重试的 codes.Unknown 区分（超时不参与 Unavailable 重试）。
	ErrRPCCallTimeout = status.Error(codes.DeadlineExceeded, "rpc call timeout")
)

// IsRetryableError reports whether err is an Unavailable status carrying the
// RetryInfo detail used as Hive's retry marker.
func IsRetryableError(err error) bool {
	if err == nil {
		return false
	}
	s, ok := status.FromError(err)
	if !ok {
		return false
	}
	if s.Code() != codes.Unavailable {
		return false
	}
	for _, detail := range s.Details() {
		if _, ok := detail.(*errdetails.RetryInfo); ok {
			return true
		}
	}
	return false
}
