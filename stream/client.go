package stream

import (
	"context"
	"sync"

	sctx "github.com/legamerdc/hive/context"
	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/stream/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// 确保 clientStream 实现 core.ClientStream 接口
var _ core.ClientStream = (*clientStream)(nil)

// clientStream 实现 core.ClientStream 接口
// 封装 gRPC 双向流，提供客户端消息收发能力
type clientStream struct {
	stream proto.StreamLib_StreamClient // gRPC 双向流
	header metadata.MD                  // 连接建立时服务端通过 ConfirmConnected 发送的 metadata

	mu      sync.Mutex // 保护并发操作和 halting 状态
	halting bool       // 是否收到 HALTING 信号

	sm proto.Message // 复用的发送消息结构体，由 mu 保护
	rm proto.Message // 复用的接收消息结构体，由调用方保证串行访问
}

// Header 返回连接建立时服务端通过 ConfirmConnected 发送的 metadata
func (c *clientStream) Header() (metadata.MD, error) {
	return c.header, nil
}

// Close 关闭 stream 发送端
// 调用后不应再发送消息，但可继续接收服务端消息
func (c *clientStream) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stream.CloseSend()
}

// Send 发送消息到服务端（Object）
//
// ctx 中可携带 TraceId 和 gRPC Metadata，会被透传到服务端
//
// 返回值：
//   - nil: 消息已成功发送到 gRPC buffer，将被可靠传输到 Object
//   - ErrHalting: Object 正在关闭，用户应断开并重连到新节点
//   - 其他错误: 网络或 gRPC 层错误
func (c *clientStream) Send(ctx context.Context, api int32, data []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.halting {
		return core.ErrHalting
	}

	m := &c.sm
	m.Reset()
	m.Api = api
	m.Data = data
	m.TraceId = sctx.GetTraceId(ctx)
	m.DeadlineUnix = sctx.GetStreamDeadline(ctx)
	if md, ok := metadata.FromOutgoingContext(ctx); ok {
		encodeMeta(md, m)
	}
	err := c.stream.Send(m)
	resetPayload(m)
	return err
}

// Recv 接收服务端发送的消息
//
// 返回的 ctx 包含从消息中解析出的 TraceId 和 Metadata
// 该方法会阻塞直到收到消息或发生错误
//
// 注意：HALTING 消息会被内部处理，不会返回给调用方
func (c *clientStream) Recv() (ctx context.Context, api int32, data []byte, err error) {
	var m *proto.Message
	if m, err = c.recv(); err != nil {
		return
	}
	ctx = context.Background()
	if m.Meta != nil {
		md := decodeMeta(m)
		ctx = metadata.NewIncomingContext(ctx, md)
	}
	if m.TraceId != "" {
		ctx = sctx.WithTraceId(ctx, m.TraceId)
	}
	api = m.Api
	data = m.Data
	resetPayload(m)
	return
}

// recv 内部接收方法，处理 HALTING 信号
//
// 当收到 HALTING 消息时：
//  1. 设置 halting=true，后续 Send() 将返回 ErrHalting
//  2. 自动调用 CloseSend() 通知服务端停止发送
//  3. 继续接收后续 NORMAL 消息（可能还有 buffer 中的消息）
func (c *clientStream) recv() (*proto.Message, error) {
	m := &c.rm
	for {
		m.Reset()
		if err := c.stream.RecvMsg(m); err != nil {
			return nil, err
		}
		switch m.Kind {
		case proto.MessageKind_NORMAL:
			return m, nil
		case proto.MessageKind_CONNECTED:
			// CONNECTED 消息只在 Connect() 阶段被消费，正常 recv 循环中不应出现。
			// 防御性忽略，继续接收下一条消息。
			continue
		case proto.MessageKind_HALTING:
			// 收到 HALTING 信号，执行两段式停止的客户端部分
			func() {
				c.mu.Lock()
				defer c.mu.Unlock()
				c.halting = true
				_ = c.stream.CloseSend() // 通知服务端不再发送，忽略错误（stream 可能已关闭）
			}()
			// 继续循环，接收可能还在 buffer 中的消息
		}
	}
}

// Client 是 Stream 客户端，用于建立与服务端的双向流连接
type Client struct {
	sc proto.StreamLibClient
}

// NewClient 创建 Stream 客户端
//
// 参数 cc 应该是已配置好 balancer 和 interceptor 的 gRPC 连接
// 连接配置应包含：
//   - StatefulKetama balancer（用于一致性哈希路由）
//   - InjectMetadataUnaryInterceptor（用于注入路由信息到 metadata）
//
// 示例：
//
//	conn, _ := grpc.NewClient(target, dialOpts...)
//	client := stream.NewClient(conn)
func NewClient(cc grpc.ClientConnInterface) *Client {
	sc := proto.NewStreamLibClient(cc)
	return &Client{sc: sc}
}

// Connect 建立 stream 连接
//
// ctx 中需要携带路由信息（ns/routeKey/objectKey），用于：
//  1. Balancer 选择正确的节点
//  2. 服务端将 stream 路由到对应的 Object
//
// 也可通过 sctx.WithHostID(ctx, "node-id") 指定目标节点，
// 此时 Balancer 将跳过一致性哈希路由，直接连接到指定节点，建立节点级别的 stream 连接。
//
// Connect 会等待服务端调用 ConfirmConnected（或框架自动确认）后才返回，
// 以保证返回时服务端已完成 Connect 处理，后续 Send 消息不会丢失。
//
// 示例：
//
//	ctx = sctx.WithNsAndObjectKey(ctx, "my-ns", "user-123")
//	stream, err := client.Connect(ctx)
//
// 返回的 ClientStream 可用于双向消息传递
func (c *Client) Connect(ctx context.Context) (core.ClientStream, error) {
	ctx = sctx.WithRetry(ctx)
	grpcStream, err := c.sc.Stream(ctx)
	if err != nil {
		return nil, err
	}
	// 等待服务端发送 CONNECTED 确认消息，不再依赖 gRPC Header()。
	// gRPC-Go 的 Header() 在服务端未发送 headers 时会吞掉错误返回 (nil, nil)，
	// 导致连接失败时误判为成功。改用 Recv() 等待应用层确认消息，
	// 当服务端 Connect 失败时，Recv() 一定会返回该错误。
	//
	// 若在 CONNECTED 之前收到其他消息（如服务端误在确认前调用了 Send），
	// 这些消息会被丢弃，以保证连接握手的可靠性。
	msg := &proto.Message{}
	for {
		msg.Reset()
		if re := grpcStream.RecvMsg(msg); re != nil {
			return nil, re
		}
		if msg.Kind == proto.MessageKind_CONNECTED {
			break
		}
		// 丢弃 CONNECTED 之前到达的消息
	}
	// 从 CONNECTED 消息中提取 metadata 作为 header
	var header metadata.MD
	if msg.Meta != nil {
		header = decodeMeta(msg)
		resetPayload(msg)
	}
	return &clientStream{stream: grpcStream, header: header}, nil
}
