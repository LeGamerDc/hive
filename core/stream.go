package core

import (
	"context"

	"google.golang.org/grpc/metadata"
)

type ClientStream interface {
	Send(ctx context.Context, api int32, data []byte) error
	Recv() (ctx context.Context, api int32, data []byte, err error)
	Close() error
	// Header 返回连接建立时服务端通过 ConfirmConnected 发送的 metadata
	Header() (metadata.MD, error)
}

// =============================================================================
// 服务端接口 (Server-side interfaces)
// =============================================================================

// ServerStream 表示一条服务端持有的双向 Stream 连接。
//
// # 连接确认机制
//
// gRPC 双向流的建立是传输层行为，不代表业务层连接已就绪。
// 例如，服务端可能需要在 Connect 回调中执行鉴权、加载状态等操作，
// 这些操作可能失败，此时应将错误传播给客户端。
//
// 框架使用应用层的 CONNECTED 确认消息传递业务层就绪状态，而非 gRPC Header()：
// gRPC-Go 的 Header() 在服务端报错时会返回 (nil, nil)，无法可靠传递连接失败信息。
// 客户端在 Connect 时会阻塞等待收到 CONNECTED 消息后才认为连接建立成功。
//
// # 方法调用约束
//
// Connect 回调（OnConnect）期间：
//   - 必须先调用 ConfirmConnected（或由框架自动调用）后，才能调用 Send。
//     在 ConfirmConnected 之前调用 Send 发出的消息会被客户端丢弃。
//   - 不应调用 Halting，Halting 用于连接建立后的优雅关闭流程。
type ServerStream interface {
	// ConfirmConnected 确认业务层连接建立成功，向客户端发送确认消息。
	//
	// md 中的键值对会作为 header metadata 传递给客户端，
	// 客户端可通过 ClientStream.Header() 获取。传入 nil 表示不携带 metadata。
	//
	// 调用约束：
	//   - 必须在 Connect 回调（OnConnect）期间调用，且最多调用一次。
	//   - 业务若自行确认，必须在 OnConnect 返回前同步完成，不得交给另一个 goroutine。
	//   - 若用户未在业务回调中调用，框架会在回调返回后自动以空 metadata 调用。
	//   - 在 Handle 或 Disconnect 中调用将返回错误。
	//   - 必须在调用 Send 之前调用；否则提前发送的消息会被客户端丢弃。
	ConfirmConnected(md metadata.MD) error

	Context() context.Context

	// Send 发送业务消息到客户端。
	//
	// 注意：在 Connect 回调中，必须在 ConfirmConnected 之后才能调用 Send。
	// 在 ConfirmConnected 之前发送的消息会被客户端丢弃，因为客户端此时
	// 仍在等待 CONNECTED 确认消息。
	Send(ctx context.Context, api int32, data []byte) error

	// Halting 发送 HALTING 消息，通知客户端 Object 即将关闭。
	// 不应在 Connect 回调（OnConnect）中调用。
	Halting() error

	// Close 强制关闭 stream 连接
	Close()
}

type StreamHandler interface {
	Handle(ctx context.Context, api int32, data []byte)
	Disconnect(ServerStream)
}

type StreamConnector interface {
	Connect(ss ServerStream) (StreamHandler, error)
}
