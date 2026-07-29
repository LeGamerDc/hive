package stream_test

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/stream"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

// =============================================================================
// Test Connectors
// =============================================================================

// sendBeforeConfirmConnector 在 ConfirmConnected 之前发送消息，
// 用于验证客户端能正确丢弃提前到达的消息。
type sendBeforeConfirmConnector struct {
	earlyCount int // ConfirmConnected 前发送的消息数量
}

func (c *sendBeforeConfirmConnector) Connect(ss core.ServerStream) (core.StreamHandler, error) {
	ctx := context.Background()
	for i := range c.earlyCount {
		_ = ss.Send(ctx, int32(i+1), []byte("early"))
	}
	_ = ss.ConfirmConnected(nil)
	_ = ss.Send(ctx, 100, []byte("post-confirm"))
	return &echoStreamHandler{ss: ss}, nil
}

// failConnector 总是拒绝连接，用于验证连接失败时的清理行为。
type failConnector struct {
	err error
}

func (c *failConnector) Connect(core.ServerStream) (core.StreamHandler, error) {
	return nil, c.err
}

// metadataConnector 使用指定的 metadata 确认连接。
type metadataConnector struct {
	md metadata.MD
}

func (c *metadataConnector) Connect(ss core.ServerStream) (core.StreamHandler, error) {
	_ = ss.ConfirmConnected(c.md)
	return &echoStreamHandler{ss: ss}, nil
}

type recvDoneSignal = <-chan struct{}

type recvDoneConnector struct {
	recvDoneCh chan recvDoneSignal
}

func (c *recvDoneConnector) Connect(ss core.ServerStream) (core.StreamHandler, error) {
	recvDone, ok := ss.(interface {
		RecvDone() <-chan struct{}
	})
	if !ok {
		return nil, assert.AnError
	}
	c.recvDoneCh <- recvDone.RecvDone()
	return &echoStreamHandler{ss: ss}, nil
}

// echoStreamHandler 将收到的消息原样回传。
type echoStreamHandler struct {
	ss core.ServerStream
}

func (h *echoStreamHandler) Handle(ctx context.Context, api int32, data []byte) {
	_ = h.ss.Send(ctx, api, data)
}

func (h *echoStreamHandler) Disconnect(core.ServerStream) {}

// =============================================================================
// Helpers
// =============================================================================

func startTestServer(t *testing.T, connector core.StreamConnector) (addr string, stop func()) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	s := grpc.NewServer()
	stream.BindStreamServer(s, nil, connector)
	go func() { _ = s.Serve(lis) }()
	return lis.Addr().String(), s.Stop
}

func dialClient(t *testing.T, addr string) (*stream.Client, func()) {
	t.Helper()
	cc, err := grpc.NewClient(
		"passthrough:///"+addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	return stream.NewClient(cc), func() { _ = cc.Close() }
}

// =============================================================================
// Tests
// =============================================================================

// TestConnect_SendBeforeConfirm_Discarded 验证服务端在 ConfirmConnected 之前
// 调用 Send 发出的消息会被客户端丢弃，且 Connect 仍然成功。
func TestConnect_SendBeforeConfirm_Discarded(t *testing.T) {
	addr, stop := startTestServer(t, &sendBeforeConfirmConnector{earlyCount: 3})
	defer stop()

	client, cleanup := dialClient(t, addr)
	defer cleanup()

	cs, err := client.Connect(context.Background())
	require.NoError(t, err, "Connect should succeed even when server sends before ConfirmConnected")
	defer func() { _ = cs.Close() }()

	// 第一条收到的消息应该是 ConfirmConnected 之后发送的，
	// ConfirmConnected 之前的 3 条消息应该已被丢弃。
	_, api, data, err := cs.Recv()
	require.NoError(t, err)
	assert.Equal(t, int32(100), api)
	assert.Equal(t, []byte("post-confirm"), data)
}

// TestConnect_Failure 验证服务端 Connect 回调返回错误时，
// 客户端 Connect 能正确收到错误，且 stream 被清理。
func TestConnect_Failure(t *testing.T) {
	connectErr := assert.AnError
	addr, stop := startTestServer(t, &failConnector{err: connectErr})
	defer stop()

	client, cleanup := dialClient(t, addr)
	defer cleanup()

	_, err := client.Connect(context.Background())
	require.Error(t, err, "Connect should fail when server rejects connection")
	assert.Contains(t, err.Error(), connectErr.Error())
}

// TestConnect_WithMetadata 验证 ConfirmConnected 携带的 metadata
// 能通过 ClientStream.Header() 正确获取。
func TestConnect_WithMetadata(t *testing.T) {
	md := metadata.Pairs(
		"x-session-id", "sess-abc",
		"x-version", "v2",
	)
	addr, stop := startTestServer(t, &metadataConnector{md: md})
	defer stop()

	client, cleanup := dialClient(t, addr)
	defer cleanup()

	cs, err := client.Connect(context.Background())
	require.NoError(t, err)
	defer func() { _ = cs.Close() }()

	header, err := cs.Header()
	require.NoError(t, err)
	assert.Equal(t, []string{"sess-abc"}, header.Get("x-session-id"))
	assert.Equal(t, []string{"v2"}, header.Get("x-version"))
}

// TestConnect_Echo 验证连接建立后正常的消息收发流程。
func TestConnect_Echo(t *testing.T) {
	addr, stop := startTestServer(t, &metadataConnector{md: nil})
	defer stop()

	client, cleanup := dialClient(t, addr)
	defer cleanup()

	cs, err := client.Connect(context.Background())
	require.NoError(t, err)
	defer func() { _ = cs.Close() }()

	err = cs.Send(context.Background(), 42, []byte("hello"))
	require.NoError(t, err)

	_, api, data, err := cs.Recv()
	require.NoError(t, err)
	assert.Equal(t, int32(42), api)
	assert.Equal(t, []byte("hello"), data)
}

func TestServerStream_RecvDoneClosedOnClientCloseSend(t *testing.T) {
	connector := &recvDoneConnector{recvDoneCh: make(chan recvDoneSignal, 1)}
	addr, stop := startTestServer(t, connector)
	defer stop()

	client, cleanup := dialClient(t, addr)
	defer cleanup()

	cs, err := client.Connect(context.Background())
	require.NoError(t, err)

	recvDone := <-connector.recvDoneCh
	select {
	case <-recvDone:
		t.Fatal("RecvDone should not be closed before client closes send")
	default:
	}

	require.NoError(t, cs.Close())
	select {
	case <-recvDone:
		// Success
	case <-time.After(time.Second):
		t.Fatal("RecvDone should be closed after client closes send")
	}
}
