package context

import (
	"context"

	"google.golang.org/grpc/metadata"
)

// GetNamespaceFromMetadata 从 gRPC incoming metadata 获取 namespace
func GetNamespaceFromMetadata(ctx context.Context) string {
	return getFirstFromMetadata(ctx, MDKeyNamespace)
}

// GetRouteKeyFromMetadata 从 gRPC incoming metadata 获取 routeKey
func GetRouteKeyFromMetadata(ctx context.Context) string {
	return getFirstFromMetadata(ctx, MDKeyRouteKey)
}

// GetObjectKeyFromMetadata 从 gRPC incoming metadata 获取 objectKey
func GetObjectKeyFromMetadata(ctx context.Context) string {
	return getFirstFromMetadata(ctx, MDKeyObjectKey)
}

// GetClientNameFromMetadata 从 gRPC incoming metadata 获取 clientName
func GetClientNameFromMetadata(ctx context.Context) string {
	return getFirstFromMetadata(ctx, MDKeyClientName)
}

// GetRouteAndObjectKeyFromMetadata 从 gRPC incoming metadata 获取 routeKey 和 objectKey
// 如果 objectKey 未设置，则返回 routeKey 作为 objectKey
func GetRouteAndObjectKeyFromMetadata(ctx context.Context) (routeKey, objectKey string) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", ""
	}
	routeKey = getFirst(md, MDKeyRouteKey)
	objectKey = getFirst(md, MDKeyObjectKey)
	if objectKey == "" {
		objectKey = routeKey
	}
	return routeKey, objectKey
}

// getFirstFromMetadata 从 gRPC incoming metadata 获取指定 key 的第一个值
func getFirstFromMetadata(ctx context.Context, key string) string {
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		return getFirst(md, key)
	}
	return ""
}

// getFirst 从 metadata.MD 获取指定 key 的第一个值
func getFirst(md metadata.MD, key string) string {
	if v := md.Get(key); len(v) > 0 {
		return v[0]
	}
	return ""
}

// ExtractFromMetadata 从 gRPC incoming metadata 提取参数到 context
// 供 server 端 interceptor 使用
// 优化：只调用一次 metadata.FromIncomingContext 避免多次 map 分配
func ExtractFromMetadata(ctx context.Context) context.Context {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return ctx
	}

	if ns := getFirst(md, MDKeyNamespace); ns != "" {
		ctx = context.WithValue(ctx, ctxKeyNamespace{}, ns)
	}

	if routeKey := getFirst(md, MDKeyRouteKey); routeKey != "" {
		ctx = context.WithValue(ctx, ctxKeyRouteKey{}, routeKey)
	}

	if objectKey := getFirst(md, MDKeyObjectKey); objectKey != "" {
		ctx = context.WithValue(ctx, ctxKeyObjectKey{}, objectKey)
	}

	return ctx
}

// InjectToMetadata 将 context 中的参数注入到 gRPC outgoing metadata
// 供 client 端 interceptor 使用
func InjectToMetadata(ctx context.Context) context.Context {
	var pairs []string

	if ns := GetNamespace(ctx); ns != "" {
		pairs = append(pairs, MDKeyNamespace, ns)
	}

	if routeKey := GetRouteKey(ctx); routeKey != "" {
		pairs = append(pairs, MDKeyRouteKey, routeKey)
	}

	if objectKey := GetObjectKey(ctx); objectKey != "" {
		pairs = append(pairs, MDKeyObjectKey, objectKey)
	}

	if len(pairs) > 0 {
		ctx = metadata.AppendToOutgoingContext(ctx, pairs...)
	}

	return ctx
}
