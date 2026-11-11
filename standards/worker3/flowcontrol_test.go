package worker3

import (
	"bytes"
	"context"
	"net"
	"runtime"
	"sync"
	"testing"

	sctx "github.com/legamerdc/hive/context"
	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/dispatcher"
	"github.com/legamerdc/hive/middleware/server"
	"github.com/legamerdc/hive/stream"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type observedStream struct {
	core.ServerStream
	haltingEntered, haltingReturned chan struct{}
	once                            sync.Once
}

func (s *observedStream) Halting() error {
	s.once.Do(func() { close(s.haltingEntered) })
	defer close(s.haltingReturned)
	return s.ServerStream.Halting()
}
func (s *observedStream) RecvDone() <-chan struct{} {
	return s.ServerStream.(interface{ RecvDone() <-chan struct{} }).RecvDone()
}

type observedConnector struct {
	d         *dispatcher.Dispatcher
	connected chan *observedStream
}

func (c *observedConnector) Connect(ss core.ServerStream) (core.StreamHandler, error) {
	s := &observedStream{ServerStream: ss, haltingEntered: make(chan struct{}), haltingReturned: make(chan struct{})}
	h, e := c.d.Connect(s)
	if e == nil {
		c.connected <- s
	}
	return h, e
}

// 真正的 HTTP/2 流控：客户端读完 CONNECTED 后不再 Recv，服务端耗尽窗口。
// 通过运行时栈观察实际阻塞在 writeQuota.get，而不是 sleep 推测发送已阻塞。
// Destroy 关闭真实 stream 之后，业务 Send 和后台 HALTING 都必须最终返回。
func TestRealGRPCFlowControlDoesNotPinBeginDestroy(t *testing.T) {
	d, m := component(t, func(string, string) (core.ObjectI, error) { return &userObject{}, nil })
	connector := &observedConnector{d: d, connected: make(chan *observedStream, 1)}
	listener := bufconn.Listen(64 * 1024)
	srv := grpc.NewServer()
	stream.BindStreamServer(srv, connector, nil)
	go func() { _ = srv.Serve(listener) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///worker3", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
		grpc.WithStaticStreamWindowSize(65535), grpc.WithStaticConnWindowSize(65535))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	k := key("flow_control")
	client, err := stream.NewClient(conn).Connect(sctx.InjectToMetadata(rpcContext(k)))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	ss := <-connector.connected
	first := make(chan error, 1)
	senderDone := async(func() {
		payload := make([]byte, 1024*1024)
		first <- ss.Send(context.Background(), 1, payload)
		_ = ss.Send(context.Background(), 2, payload)
	})
	require.NoError(t, <-first)
	eventually(t, func() bool {
		stack := make([]byte, 1024*1024)
		n := runtime.Stack(stack, true)
		return bytes.Contains(stack[:n], []byte("transport.(*writeQuota).get"))
	})
	require.False(t, channelDone(senderDone))
	require.True(t, d.Destroy(k.Namespace, k.ObjectKey))
	await(t, ss.haltingEntered)
	eventually(t, func() bool { return !m.Exist(k) })
	await(t, senderDone)
	await(t, ss.haltingReturned)
}

type closingHealthServer struct {
	grpc_health_v1.UnimplementedHealthServer
	result error
}

func (s *closingHealthServer) Check(context.Context, *grpc_health_v1.HealthCheckRequest) (*grpc_health_v1.HealthCheckResponse, error) {
	return &grpc_health_v1.HealthCheckResponse{Status: grpc_health_v1.HealthCheckResponse_SERVING}, core.CloseObject(s.result)
}

// 进程内关闭标记经过真实 gRPC 序列化后只剩普通结果，不会级联关闭调用它的上游对象。
func TestNetworkCloseResultDoesNotCloseUpstream(t *testing.T) {
	for _, result := range []error{nil, core.ErrRetry} {
		t.Run(status.Code(result).String(), func(t *testing.T) {
			downstreamObject := &userObject{}
			downstream, downManager := component(t, func(string, string) (core.ObjectI, error) { return downstreamObject, nil })
			listener := bufconn.Listen(64 * 1024)
			srv := grpc.NewServer(grpc.UnaryInterceptor(server.ObjectDispatcherUnaryInterceptor(downstream)))
			grpc_health_v1.RegisterHealthServer(srv, &closingHealthServer{result: result})
			go func() { _ = srv.Serve(listener) }()
			t.Cleanup(srv.Stop)
			conn, err := grpc.NewClient("passthrough:///downstream", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })
			upstream, upManager := component(t, func(string, string) (core.ObjectI, error) { return &userObject{}, nil })
			upKey, downKey := key("upstream"), key("downstream")
			ready(t, upManager, upKey)
			resp, err := server.ObjectDispatcherUnaryInterceptor(upstream)(rpcContext(upKey), nil, &grpc.UnaryServerInfo{FullMethod: "/upstream/Call"}, func(context.Context, any) (any, error) {
				return grpc_health_v1.NewHealthClient(conn).Check(sctx.InjectToMetadata(rpcContext(downKey)), &grpc_health_v1.HealthCheckRequest{})
			})
			require.Equal(t, status.Code(result), status.Code(err))
			if result == nil {
				require.Equal(t, grpc_health_v1.HealthCheckResponse_SERVING, resp.(*grpc_health_v1.HealthCheckResponse).Status)
			} else {
				require.Equal(t, status.Convert(result).Message(), status.Convert(err).Message())
				require.True(t, core.IsRetryableError(err))
			}
			_, marked := core.DecodeCloseObject(err)
			require.False(t, marked)
			eventually(t, func() bool { return !downManager.Exist(downKey) })
			require.EqualValues(t, 1, downstreamObject.destroyed.Load())
			require.EqualValues(t, core.Requested, downstreamObject.reason.Load())
			require.True(t, upManager.Exist(upKey))
		})
	}
}
