// Package context 统一管理 Hive 的 context key 与 gRPC metadata key。
//
// 框架用 namespace / routeKey / objectKey 三个值完成路由与对象定位，它们在进程内以
// context value 传递，跨进程时以 gRPC metadata 传递。本包把两套 key 的定义和存取
// 集中在一处，避免各处自行拼字符串。
//
// 接口按 inject / extract 分离：
//
//   - inject.go：With* 系列，只往 context 里写 value，不碰 metadata
//   - extract.go：Get* 系列，只从 context value 读取
//   - metadata.go：InjectToMetadata / ExtractFromMetadata 及 Get*FromMetadata，负责与
//     gRPC metadata 互转
//
// metadata 的注入与提取由 middleware 完成，业务代码通常不直接调用：client 端由
// middleware/client 的 InjectMetadataUnaryInterceptor 把 context value 写进 outgoing
// metadata；server 端由 middleware/server 的拦截器把 incoming metadata 还原成 context value。
//
// 最小示例（client 端设置 → server 端读取）：
//
//	// client：只设置 context value
//	ctx = sctx.WithNsAndObjectKey(ctx, "game", "user-123")
//	resp, err := cli.DoSomething(ctx, req) // 拦截器负责写入 metadata
//
//	// server：拦截器已还原 context value
//	routeKey, objectKey := sctx.GetRouteAndObjectKey(ctx)
//
// 调用约束：objectKey 未单独设置时默认等于 routeKey；两者不同时用
// WithRouteAndObjectKey / WithNsRouteAndObjectKey 显式指定。
package context

import (
	"context"
)

// WithObjectKey 设置 objectKey
// routeKey 默认等于 objectKey
func WithObjectKey(ctx context.Context, objectKey string) context.Context {
	ctx = context.WithValue(ctx, ctxKeyRouteKey{}, objectKey)
	ctx = context.WithValue(ctx, ctxKeyObjectKey{}, objectKey)
	return ctx
}

// WithNsAndObjectKey 设置 namespace 和 objectKey
// routeKey 默认等于 objectKey
func WithNsAndObjectKey(ctx context.Context, ns, objectKey string) context.Context {
	ctx = context.WithValue(ctx, ctxKeyNamespace{}, ns)
	ctx = context.WithValue(ctx, ctxKeyRouteKey{}, objectKey)
	ctx = context.WithValue(ctx, ctxKeyObjectKey{}, objectKey)
	return ctx
}

// WithRouteAndObjectKey 设置 routeKey 和 objectKey
// 当 routeKey 和 objectKey 不同时使用此方法
func WithRouteAndObjectKey(ctx context.Context, routeKey, objectKey string) context.Context {
	ctx = context.WithValue(ctx, ctxKeyRouteKey{}, routeKey)
	ctx = context.WithValue(ctx, ctxKeyObjectKey{}, objectKey)
	return ctx
}

// WithNsRouteAndObjectKey 设置 namespace、routeKey 和 objectKey
func WithNsRouteAndObjectKey(ctx context.Context, ns, routeKey, objectKey string) context.Context {
	ctx = context.WithValue(ctx, ctxKeyNamespace{}, ns)
	ctx = context.WithValue(ctx, ctxKeyRouteKey{}, routeKey)
	ctx = context.WithValue(ctx, ctxKeyObjectKey{}, objectKey)
	return ctx
}

// WithNamespace 设置 namespace
func WithNamespace(ctx context.Context, ns string) context.Context {
	return context.WithValue(ctx, ctxKeyNamespace{}, ns)
}

// Deprecated: use [WithHostID] instead.
//
//go:fix inline
func WithHostName(ctx context.Context, hostName string) context.Context {
	return WithHostID(ctx, hostName)
}

// WithHostID 设置目标 host ID
// picker 优先使用 provider.NodeIDI.ID；未实现 NodeIDI 时使用 RegisterKey。
// Migrating 节点不会被选择。
func WithHostID(ctx context.Context, hostID string) context.Context {
	return context.WithValue(ctx, ctxKeyHostID{}, hostID)
}

// WithRetry 标记为重试请求
// balancer 会强制重新 pick 而不使用缓存
func WithRetry(ctx context.Context) context.Context {
	return context.WithValue(ctx, ctxKeyRetry{}, struct{}{})
}

// WithTraceId 设置跟踪ID
// traceId 用于分布式追踪，会传递到服务端
func WithTraceId(ctx context.Context, traceId string) context.Context {
	return context.WithValue(ctx, ctxKeyTraceId{}, traceId)
}

// AttachObject 注入 Object 实例到 context
// 由 dispatcher 在处理请求时调用
func AttachObject(ctx context.Context, obj any) context.Context {
	return context.WithValue(ctx, ctxKeyObject{}, obj)
}

// WithStreamDeadline 设置 stream 消息的 deadline（unix 秒时间戳）。
// 客户端发送时会将此值写入 proto Message 的 deadline_unix 字段，
// 服务端接收时会从该字段还原到 context 中。
// 传入 0 或负值等同于不设置 deadline。
func WithStreamDeadline(ctx context.Context, unixSec int64) context.Context {
	return context.WithValue(ctx, ctxKeyStreamDeadline{}, unixSec)
}
