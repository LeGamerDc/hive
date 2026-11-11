package core

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func TestCloseObjectRoundTrip(t *testing.T) {
	st, err := status.New(codes.Unavailable, "retry later").WithDetails(
		&errdetails.RetryInfo{}, &errdetails.ErrorInfo{Reason: "business"})
	require.NoError(t, err)
	for _, result := range []error{nil, errors.New("ordinary"), st.Err()} {
		mark := CloseObject(result)
		require.NotNil(t, mark)
		for _, wrapped := range []error{mark, fmt.Errorf("outer: %w", mark), CloseObject(mark), CloseObject(fmt.Errorf("outer: %w", mark))} {
			got, ok := DecodeCloseObject(wrapped)
			require.True(t, ok)
			if result == nil {
				require.Nil(t, got)
			} else {
				require.Same(t, result, got, "must restore the original error value")
			}
		}
		got, ok := DecodeCloseObject(result)
		require.False(t, ok)
		if result == nil {
			require.Nil(t, got)
		} else {
			require.Same(t, result, got)
		}
		if result != nil {
			require.ErrorIs(t, mark, result)
			require.Equal(t, result.Error(), mark.Error())
			require.Equal(t, status.Code(result), status.Code(mark))
			require.Equal(t, status.Convert(result).Proto(), status.Convert(mark).Proto())
			require.Equal(t, IsRetryableError(result), IsRetryableError(mark))
		}
	}
	require.Equal(t, codes.Unknown, status.Code(CloseObject(nil)))
	require.False(t, IsRetryableError(CloseObject(nil)))
	require.ErrorIs(t, CloseObject(ErrRetry), ErrRetry)
}

// No Hive interceptor is installed: this exercises the marker's fallback on the wire.
type closeErrorServer struct {
	grpc_health_v1.UnimplementedHealthServer
	errors map[string]error
}

func (s *closeErrorServer) Check(_ context.Context, req *grpc_health_v1.HealthCheckRequest) (*grpc_health_v1.HealthCheckResponse, error) {
	return &grpc_health_v1.HealthCheckResponse{}, s.errors[req.Service]
}

func TestCloseObjectGRPCFallback(t *testing.T) {
	results := map[string]error{
		"nil":      nil,
		"ordinary": errors.New("ordinary"),
		"status":   ErrRetry,
		"canceled": context.Canceled,
		"deadline": context.DeadlineExceeded,
	}
	svc := &closeErrorServer{errors: make(map[string]error)}
	for name, result := range results {
		svc.errors[name] = result
		svc.errors[name+"/marked"] = CloseObject(result)
	}
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	grpc_health_v1.RegisterHealthServer(srv, svc)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///test",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	client := grpc_health_v1.NewHealthClient(conn)
	for name := range results {
		t.Run(name, func(t *testing.T) {
			_, plain := client.Check(t.Context(), &grpc_health_v1.HealthCheckRequest{Service: name})
			_, marked := client.Check(t.Context(), &grpc_health_v1.HealthCheckRequest{Service: name + "/marked"})
			if name == "nil" {
				require.NoError(t, plain)
				require.Equal(t, codes.Unknown, status.Code(marked))
			} else {
				require.Equal(t, status.Convert(plain).Proto(), status.Convert(marked).Proto())
			}
			_, ok := DecodeCloseObject(marked)
			require.False(t, ok, "marker must not cross the network")
		})
	}
}
