package core

import (
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// gRPC 错误，使用 codes.Unavailable 标记需要 retry 的错误
var (
	// ErrWrongNode 请求到达了错误的节点
	ErrWrongNode = status.Error(codes.Unavailable, "wrong node")

	// ErrObjectMoved 对象已迁移
	ErrObjectMoved = status.Error(codes.Unavailable, "object moved")

	// ErrWrongFlag 分布式锁冲突
	ErrWrongFlag = status.Error(codes.Unavailable, "wrong flag")

	// ErrRetry 临时错误，需要重试
	ErrRetry = status.Error(codes.Unavailable, "retry")

	// ErrObjectBusy 对象队列满
	ErrObjectBusy = status.Error(codes.Unavailable, "object busy")

	// ErrClosing Dispatcher 正在关闭
	ErrClosing = status.Error(codes.Unavailable, "closing")

	// ErrObjectNotExist 对象不存在
	ErrObjectNotExist = status.Error(codes.NotFound, "object not exist")

	// ErrServerPanic 服务端 panic
	ErrServerPanic = status.Error(codes.Internal, "server panic")

	// ErrHalting Object 正在关闭
	ErrHalting = status.Error(codes.Unavailable, "halting")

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

// IsRetryableError 判断是否是可重试的错误
func IsRetryableError(err error) bool {
	if err == nil {
		return false
	}
	s, ok := status.FromError(err)
	if !ok {
		return false
	}
	return s.Code() == codes.Unavailable
}
