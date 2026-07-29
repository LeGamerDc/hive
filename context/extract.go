package context

import (
	"context"
)

// GetNamespace 从 context 获取 namespace
func GetNamespace(ctx context.Context) string {
	if v, ok := ctx.Value(ctxKeyNamespace{}).(string); ok {
		return v
	}
	return ""
}

// GetRouteKey 从 context 获取 routeKey
func GetRouteKey(ctx context.Context) string {
	if v, ok := ctx.Value(ctxKeyRouteKey{}).(string); ok {
		return v
	}
	return ""
}

// GetObjectKey 从 context 获取 objectKey
func GetObjectKey(ctx context.Context) string {
	if v, ok := ctx.Value(ctxKeyObjectKey{}).(string); ok {
		return v
	}
	return ""
}

// GetRouteAndObjectKey 同时获取 routeKey 和 objectKey
// 如果 objectKey 未设置，则返回 routeKey 作为 objectKey
func GetRouteAndObjectKey(ctx context.Context) (routeKey, objectKey string) {
	routeKey = GetRouteKey(ctx)
	objectKey = GetObjectKey(ctx)
	if objectKey == "" {
		objectKey = routeKey
	}
	return routeKey, objectKey
}

// Deprecated: use [GetHostID] instead.
//
//go:fix inline
func GetHostName(ctx context.Context) string {
	return GetHostID(ctx)
}

// GetHostID 获取目标 host ID
// 用于 picker 按逻辑 ID 选择非 Migrating 节点
func GetHostID(ctx context.Context) string {
	if v, ok := ctx.Value(ctxKeyHostID{}).(string); ok {
		return v
	}
	return ""
}

// IsRetry 判断是否是重试请求
func IsRetry(ctx context.Context) bool {
	return ctx.Value(ctxKeyRetry{}) != nil
}

// GetTraceId 从 context 获取跟踪ID
func GetTraceId(ctx context.Context) string {
	if v, ok := ctx.Value(ctxKeyTraceId{}).(string); ok {
		return v
	}
	return ""
}

// GetObject 获取注入的 Object 实例
// 在 Object 的 handler 中使用，获取当前正在处理请求的 Object
func GetObject(ctx context.Context) any {
	return ctx.Value(ctxKeyObject{})
}

// GetStreamDeadline 获取 stream 消息的 deadline（unix 秒时间戳）。
// 返回 0 表示未设置 deadline。
func GetStreamDeadline(ctx context.Context) int64 {
	if v, ok := ctx.Value(ctxKeyStreamDeadline{}).(int64); ok {
		return v
	}
	return 0
}
