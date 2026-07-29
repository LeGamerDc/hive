// Package stream 提供基于 gRPC 双向流的 Stateful Stream 实现。
//
// Stream 模块是 Hive 框架的长连接通信组件，支持：
//   - 客户端与 Object 之间的双向消息传递
//   - TraceId 和 gRPC Metadata 的透传
//   - 两段式停止（Halting）机制，确保消息不丢失
//
// 架构设计：
//
//	Client                         Server
//	   │                              │
//	   │  Connect (with routeKey)     │
//	   │─────────────────────────────▶│
//	   │                              │  Connector.Connect()
//	   │                              │  -> Object.OnConnect()
//	   │◀─────────────────────────────│
//	   │                              │
//	   │  Send (api, data)            │
//	   │─────────────────────────────▶│  handler.Handle()
//	   │                              │
//	   │  Recv (api, data)            │
//	   │◀─────────────────────────────│  ss.Send()
//	   │                              │
//	   │  (Object stopping)           │
//	   │  Recv HALTING                │
//	   │◀─────────────────────────────│  ss.Halting()
//	   │                              │
//	   │  CloseSend()                 │
//	   │─────────────────────────────▶│
//	   │                              │  handler.Disconnect()
package stream

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/legamerdc/hive/algo/utils/panicwrap"
	sctx "github.com/legamerdc/hive/context"
	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/internal/metrics"
	"github.com/legamerdc/hive/stream/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// confirmState 表示 ConfirmConnected 的状态
const (
	confirmStateConnecting int32 = 0 // 初始状态，Connect 回调执行期间
	confirmStateDone       int32 = 1 // ConfirmConnected 已被调用（用户或框架自动调用）
	confirmStateClosed     int32 = 2 // Connect 失败，不允许再调用 ConfirmConnected
)

// ServerStream 是 core.ServerStream 的类型别名，方便外部使用
type ServerStream = core.ServerStream

// serverStream 实现 core.ServerStream 接口
// 封装 gRPC 双向流，提供线程安全的消息收发能力
type serverStream struct {
	stream proto.StreamLib_StreamServer // gRPC 双向流

	mu       sync.Mutex         // 保护并发 send 操作
	ctx      context.Context    // 连接的 context，用于取消控制
	cf       context.CancelFunc // 取消函数，用于关闭连接
	recvDone chan struct{}      // 接收循环结束信号：客户端 CloseSend 后 Recv 返回 EOF

	sm proto.Message // 复用的发送消息结构体，由 mu 保护
	rm proto.Message // 复用的接收消息结构体，由单 goroutine 串行访问

	// confirmState 跟踪 ConfirmConnected 的调用状态
	// 状态转移：confirmStateConnecting -> confirmStateDone（用户调用或框架自动调用）
	//           confirmStateConnecting -> confirmStateClosed（Connect 失败）
	confirmState atomic.Int32
}

// Send 发送业务消息到客户端。
// ctx 中可携带 TraceId 和 gRPC Metadata，会被透传到客户端。
func (s *serverStream) Send(ctx context.Context, api int32, data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	m := &s.sm
	m.Reset()
	m.Api = api
	m.Data = data
	m.TraceId = sctx.GetTraceId(ctx)
	if md, ok := metadata.FromOutgoingContext(ctx); ok {
		encodeMeta(md, m)
	}
	err := s.stream.Send(m)
	resetPayload(m)
	return err
}

// Recv 接收客户端发送的消息
// 返回的 ctx 包含从消息中解析出的 TraceId 和 Metadata
func (s *serverStream) Recv() (ctx context.Context, api int32, data []byte, err error) {
	m := &s.rm
	m.Reset()
	if err = s.stream.RecvMsg(m); err != nil {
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
	if m.DeadlineUnix != 0 {
		ctx = sctx.WithStreamDeadline(ctx, m.DeadlineUnix)
	}
	api = m.Api
	data = m.Data
	resetPayload(m)
	return
}

// sendConnected 发送应用层 CONNECTED 确认消息到客户端。
// 客户端通过 Recv 收到此消息后才认为连接建立成功。
// md 为可选的 metadata，会编码到消息的 Meta 字段中。
func (s *serverStream) sendConnected(md metadata.MD) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := &s.sm
	m.Reset()
	m.Kind = proto.MessageKind_CONNECTED
	if md != nil {
		encodeMeta(md, m)
	}
	err := s.stream.Send(m)
	resetPayload(m)
	return err
}

// 客户端收到 HALTING 后会：
//  1. 设置 halting 标志，后续 Send() 返回 ErrHalting
//  2. 调用 CloseSend() 关闭发送端
func (s *serverStream) Halting() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := &s.sm
	m.Reset()
	m.Kind = proto.MessageKind_HALTING
	return s.stream.Send(m)
}

// Close 强制关闭 stream 连接
// 通过取消 context 来终止 Stream() 方法中的接收循环
func (s *serverStream) Close() {
	s.cf()
}

// ConfirmConnected 确认业务层连接建立成功，向客户端发送确认消息。
//
// gRPC 双向流的建立是传输层行为，不代表业务层连接已就绪。
// 服务端可能需要在 Connect 回调中执行鉴权、加载状态等操作，
// 这些操作可能失败，此时应返回 error 将错误传播给客户端。
// 客户端在 Connect 时会阻塞等待收到此确认消息后才认为连接建立成功。
//
// md 中的键值对会作为 header metadata 传递给客户端，
// 客户端可通过 ClientStream.Header() 获取。传入 nil 表示不携带 metadata。
//
// 调用约束：
//   - 必须在 Connect 回调（OnConnect）期间调用，且最多调用一次。
//   - 若用户未在 Connect 回调中调用，框架会在 Connect 返回后自动以空 metadata 调用。
//   - 在 Handle 或 Disconnect 中调用将返回错误。
//   - 必须在调用 Send 之前调用；否则提前发送的消息会被客户端丢弃。
func (s *serverStream) ConfirmConnected(md metadata.MD) error {
	if !s.confirmState.CompareAndSwap(confirmStateConnecting, confirmStateDone) {
		switch s.confirmState.Load() {
		case confirmStateDone:
			return errors.New("ConfirmConnected already called")
		default:
			return errors.New("ConfirmConnected can only be called during Connect")
		}
	}
	return s.sendConnected(md)
}

// Context 返回 stream 连接的 context
func (s *serverStream) Context() context.Context {
	return s.ctx
}

// RecvDone 返回服务端接收循环结束信号。
// 该信号在 RecvMsg 返回错误（通常是客户端 CloseSend 导致的 EOF）后关闭。
func (s *serverStream) RecvDone() <-chan struct{} {
	return s.recvDone
}

// Server 实现 gRPC StreamLib 服务
// 负责接收 stream 连接并路由到对应的 Connector
type Server struct {
	objectConnector core.StreamConnector // Object 级别的连接器（有 ObjectKey）
	hostConnector   core.StreamConnector // Host 级别的连接器（无 ObjectKey）
	proto.UnimplementedStreamLibServer
}

// Stream 处理双向流连接
//
// 处理流程：
//  1. 根据 context 中是否有 ObjectKey 选择 Connector
//  2. 调用 Connector.Connect() 获取 StreamHandler
//  3. 启动 goroutine 持续接收消息并调用 handler.Handle()
//  4. 等待 context 取消（Close() 被调用或连接断开）
//  5. 调用 handler.Disconnect() 执行清理
//
// 注意：
//   - 消息接收和 Handle 调用在独立 goroutine 中执行
//   - handler.Handle() 中的 panic 会被捕获，不会导致 stream 断开
//   - Disconnect() 在所有消息处理完毕后才会被调用
func (s *Server) Stream(stream proto.StreamLib_StreamServer) (err error) {
	// 从 gRPC incoming metadata 中提取路由信息到 context
	streamCtx := sctx.ExtractFromMetadata(stream.Context())
	var (
		handler    core.StreamHandler
		ctx, cf    = context.WithCancel(streamCtx)
		ss         = &serverStream{stream: stream, cf: cf, ctx: ctx, recvDone: make(chan struct{})}
		connector  = s.objectConnector
		streamType = metrics.StreamTypeObject
	)
	// 根据是否有 ObjectKey 选择 Connector
	// 有 ObjectKey: 路由到具体 Object
	// 无 ObjectKey: 路由到 Host（节点级别的连接）
	if sctx.GetObjectKey(ctx) == "" {
		connector = s.hostConnector
		streamType = metrics.StreamTypeHost
	}
	if connector == nil {
		return core.ErrStreamUnimplemented
	}
	if handler, err = connector.Connect(ss); err != nil {
		// 标记为 closed，防止 Connect 内部并发 goroutine 的晚期调用
		ss.confirmState.CompareAndSwap(confirmStateConnecting, confirmStateClosed)
		cf()
		return err
	}
	// 若用户未在 Connect 回调中调用 ConfirmConnected，框架自动发送 CONNECTED 确认消息
	if ss.confirmState.CompareAndSwap(confirmStateConnecting, confirmStateDone) {
		_ = ss.sendConnected(nil)
	}
	// Record stream connection
	metrics.StreamConnectionInc(streamType)
	defer metrics.StreamConnectionDec(streamType)

	// 启动消息接收循环
	go func() {
		var (
			ctx1 context.Context
			api  int32
			data []byte
			e    error
		)
		defer cf() // 接收结束时取消 context，触发 Disconnect
		defer close(ss.recvDone)
		for {
			if ctx1, api, data, e = ss.Recv(); e != nil {
				return // 接收错误（EOF 或网络错误）时退出循环
			}
			// panicwrap 捕获 Handle 中的 panic，避免影响 stream
			_ = panicwrap.Do3(handler.Handle, ctx1, api, data)
		}
	}()
	<-ctx.Done() // 等待 context 取消（Close 或接收循环结束）
	handler.Disconnect(ss)
	return nil
}

// BindStreamServer 将 Stream Server 绑定到 gRPC Server
//
// 参数：
//   - s: gRPC Server 实例
//   - objectConnector: Object 级别的连接器，通常使用 Dispatcher
//   - hostConnector: Host 级别的连接器，用于节点级别的 stream
//
// 注意：
//   - 如果 objectConnector 为 nil，建立 Object 级别 stream 连接时将返回 ErrStreamUnimplemented 错误
//   - 如果 hostConnector 为 nil，建立 Host 级别 stream 连接时将返回 ErrStreamUnimplemented 错误
//
// 示例：
//
//	stream.BindStreamServer(grpcServer, dispatcher, hostConnector)
func BindStreamServer(s *grpc.Server, objectConnector, hostConnector core.StreamConnector) {
	proto.RegisterStreamLibServer(s, &Server{objectConnector: objectConnector, hostConnector: hostConnector})
}
