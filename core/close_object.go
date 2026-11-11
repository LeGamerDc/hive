package core

import (
	"errors"

	"google.golang.org/grpc/status"
)

// CloseObject 请求在本次回调返回后关闭当前对象。
// result 是调用方最终看到的结果，nil 表示成功并关闭，例如：
//
//	return resp, core.CloseObject(nil)
//
// 标记只在进程内传递，由 hive 拦截器或 ManagedObject.Tick 还原并登记关闭请求；
// WorkerManager 需要消费 CloseRequested 才会执行关闭。Init 不能请求关闭自己，
// Init 结果会被还原为失败（result 为 nil 时改为 FailedPrecondition）。
// 嵌套 CloseObject 不叠加；DecodeCloseObject 支持 errors.As / %w 包装，
// 还原后只保留 result，丢弃外层包装文字。
//
// 经得起包装、经不起改写；改写错误的拦截器必须放在 hive 拦截器外层。
// 例如 status.Error(code, err.Error()) 会丢失标记，关闭请求不再生效。
//
// 未还原时，errors.Is 可穿透到 result；status 错误保留 code、message、details，
// 普通错误按 gRPC 原有规则处理。CloseObject(nil) 本身非 nil，未经还原会成为
// Unknown 错误。标记不会自动附加 RetryInfo，也不能经过网络触发上游对象关闭。
func CloseObject(result error) error {
	if decoded, ok := DecodeCloseObject(result); ok {
		result = decoded
	}
	return &closeObjectError{result: result}
}

// DecodeCloseObject 用 errors.As 识别关闭标记，返回标记中的原始 result（含 nil）。
// 不是标记时原样返回 (err, false)。
func DecodeCloseObject(err error) (result error, ok bool) {
	if err == nil {
		return nil, false
	}
	var mark *closeObjectError
	if errors.As(err, &mark) {
		return mark.result, true
	}
	return err, false
}

type closeObjectError struct {
	result error
}

func (e *closeObjectError) Unwrap() error { return e.result }

func (e *closeObjectError) Error() string {
	if e.result != nil {
		return e.result.Error()
	}
	return "close object"
}

func (e *closeObjectError) GRPCStatus() *status.Status {
	if s, ok := status.FromError(e.result); ok {
		return s
	}
	return nil
}
