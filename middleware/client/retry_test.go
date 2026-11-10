package client

import (
	"context"
	"errors"
	"testing"

	"github.com/legamerdc/hive/core"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRetryOptionShouldRetry(t *testing.T) {
	tests := []struct {
		name   string
		option RetryOption
		err    error
		want   bool
	}{
		{
			name: "hive retry detail",
			err:  core.NewRetryableError("retry"),
			want: true,
		},
		{
			name: "plain unavailable",
			err:  status.Error(codes.Unavailable, "network error"),
			want: false,
		},
		{
			name: "additional status code",
			option: RetryOption{
				RetryStatusCodes: []codes.Code{codes.ResourceExhausted},
			},
			err:  status.Error(codes.ResourceExhausted, "busy"),
			want: true,
		},
		{
			name: "explicitly opt into all unavailable errors",
			option: RetryOption{
				RetryStatusCodes: []codes.Code{codes.Unavailable},
			},
			err:  status.Error(codes.Unavailable, "network error"),
			want: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.option.shouldRetry(tt.err); got != tt.want {
				t.Errorf("shouldRetry() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestNodeErrRetryUnaryInterceptorRequiresRetryDetail(t *testing.T) {
	tests := []struct {
		name         string
		firstErr     error
		wantAttempts int
	}{
		{
			name:         "plain unavailable is not retried",
			firstErr:     status.Error(codes.Unavailable, "network error"),
			wantAttempts: 1,
		},
		{
			name:         "marked unavailable is retried",
			firstErr:     core.NewRetryableError("retry"),
			wantAttempts: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			attempts := 0
			invoker := func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
				attempts++
				if attempts == 1 {
					return tt.firstErr
				}
				return nil
			}
			interceptor := NodeErrRetryUnaryInterceptor(RetryOption{MaxAttempts: 1})

			err := interceptor(context.Background(), "/test.Service/Method", nil, nil, nil, invoker)
			if tt.wantAttempts == 1 && !errors.Is(err, tt.firstErr) {
				t.Fatalf("interceptor error = %v, want %v", err, tt.firstErr)
			}
			if tt.wantAttempts > 1 && err != nil {
				t.Fatalf("interceptor error = %v, want nil", err)
			}
			if attempts != tt.wantAttempts {
				t.Fatalf("attempts = %d, want %d", attempts, tt.wantAttempts)
			}
		})
	}
}
