package client

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/tests/testpb"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type retryNetworkService struct {
	testpb.UnimplementedTestServiceServer
	firstErr error
	calls    atomic.Int32
}

func (s *retryNetworkService) Echo(_ context.Context, req *testpb.EchoRequest) (*testpb.EchoResponse, error) {
	if s.calls.Add(1) == 1 {
		return nil, s.firstErr
	}
	return &testpb.EchoResponse{Message: req.Message}, nil
}

// Use a TCP connection so errors pass through gRPC status trailers and protobuf
// encoding, rather than testing the interceptor with an in-process invoker.
func newRetryNetworkClient(t *testing.T, service *retryNetworkService, interceptors ...grpc.UnaryClientInterceptor) testpb.TestServiceClient {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	testpb.RegisterTestServiceServer(server, service)
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = server.Serve(lis)
	}()
	t.Cleanup(func() {
		server.Stop()
		_ = lis.Close()
		<-serveDone
	})

	conn, err := grpc.NewClient("passthrough:///"+lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(interceptors...),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return testpb.NewTestServiceClient(conn)
}

func TestRetryInfoSurvivesGRPCNetwork(t *testing.T) {
	service := &retryNetworkService{firstErr: core.ErrWrongNode}
	client := newRetryNetworkClient(t, service)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err := client.Echo(ctx, &testpb.EchoRequest{})
	if status.Code(err) != codes.Unavailable || !core.IsRetryableError(err) {
		t.Fatalf("received error = %v, want retryable Unavailable", err)
	}
	var hasRetryInfo bool
	for _, detail := range status.Convert(err).Details() {
		if _, ok := detail.(*errdetails.RetryInfo); ok {
			hasRetryInfo = true
		}
	}
	if !hasRetryInfo {
		t.Fatal("RetryInfo missing after gRPC transport")
	}
	if got := service.calls.Load(); got != 1 {
		t.Fatalf("server calls = %d, want 1 without retry interceptor", got)
	}
}

func TestUnaryRetryAcrossGRPCNetwork(t *testing.T) {
	markedInternal, err := status.New(codes.Internal, "internal").WithDetails(&errdetails.RetryInfo{})
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name      string
		serverErr error
		wantCode  codes.Code
		wantCalls int32
	}{
		{
			name:      "framework error retries",
			serverErr: core.ErrWrongNode,
			wantCode:  codes.OK,
			wantCalls: 2,
		},
		{
			name:      "plain unavailable does not retry",
			serverErr: status.Error(codes.Unavailable, "unavailable"),
			wantCode:  codes.Unavailable,
			wantCalls: 1,
		},
		{
			name:      "retry detail on another code does not retry",
			serverErr: markedInternal.Err(),
			wantCode:  codes.Internal,
			wantCalls: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			service := &retryNetworkService{firstErr: tt.serverErr}
			client := newRetryNetworkClient(t, service,
				NodeErrRetryUnaryInterceptor(RetryOption{MaxAttempts: 1}),
			)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			resp, err := client.Echo(ctx, &testpb.EchoRequest{Message: "test"})
			if got := status.Code(err); got != tt.wantCode {
				t.Fatalf("RPC code = %v, want %v (error: %v)", got, tt.wantCode, err)
			}
			if got := service.calls.Load(); got != tt.wantCalls {
				t.Fatalf("server calls = %d, want %d", got, tt.wantCalls)
			}
			if tt.wantCode == codes.OK && (resp == nil || resp.Message != "test") {
				t.Fatalf("response = %v, want echoed message", resp)
			}
		})
	}
}
