package context

// Context keys（私有类型，防止外部冲突）
type (
	ctxKeyNamespace      struct{}
	ctxKeyRouteKey       struct{}
	ctxKeyObjectKey      struct{}
	ctxKeyHostID         struct{}
	ctxKeyRetry          struct{}
	ctxKeyObject         struct{}
	ctxKeyTraceId        struct{}
	ctxKeyStreamDeadline struct{}
)

// Metadata keys（用于 gRPC metadata）
const (
	// MDKeyNamespace 命名空间
	MDKeyNamespace = "ns"

	// MDKeyRouteKey 路由键
	MDKeyRouteKey = "grpc_balance_id"

	// MDKeyObjectKey 对象键
	MDKeyObjectKey = "object_key"

	// MDKeyClientName 客户端名称
	MDKeyClientName = "client_name"

	// MDKeyConnectionTimeout 连接超时秒数
	MDKeyConnectionTimeout = "connection_timeout_sec"
)
