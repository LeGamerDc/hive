package client

import (
	"context"
	"slices"
	"time"

	sctx "github.com/legamerdc/hive/context"
	"github.com/legamerdc/hive/core"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// RetryOption configures the retry behavior
type RetryOption struct {
	// MaxAttempts is the maximum number of retry attempts
	MaxAttempts int

	// InitialBackoff is the initial backoff duration
	// Each retry doubles the backoff, up to 1 second
	InitialBackoff time.Duration

	// RetryStatusCodes is an additional list of status codes to retry.
	// An Unavailable error is retried by default only when it carries Hive's
	// retry detail; add codes.Unavailable here to opt into retrying all of them.
	RetryStatusCodes []codes.Code
}

// DefaultRetryOption returns the default retry options
func DefaultRetryOption() RetryOption {
	return RetryOption{
		MaxAttempts:      8,
		InitialBackoff:   time.Millisecond * 50,
		RetryStatusCodes: nil,
	}
}

// shouldRetry checks if the error should be retried
func (o *RetryOption) shouldRetry(e error) bool {
	if core.IsRetryableError(e) {
		return true
	}
	return slices.Contains(o.RetryStatusCodes, status.Convert(e).Code())
}

// waitBackoff waits for the backoff duration or until context is cancelled
func (o *RetryOption) waitBackoff(ctx context.Context, retry int) bool {
	backOff := min(o.InitialBackoff*time.Duration(1<<retry), time.Second)
	t := time.NewTimer(backOff)
	select {
	case <-ctx.Done():
		if !t.Stop() {
			<-t.C
		}
		return false
	case <-t.C:
		return true
	}
}

// NodeErrRetryUnaryInterceptor retries RPC calls on retriable errors
// This interceptor is required to handle node migration properly
// It marks retry requests so the balancer will force re-pick
func NodeErrRetryUnaryInterceptor(opts ...RetryOption) grpc.UnaryClientInterceptor {
	var option RetryOption
	if len(opts) >= 1 {
		option = opts[0]
	} else {
		option = DefaultRetryOption()
	}

	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		// First attempt
		err := invoker(ctx, method, req, reply, cc, opts...)
		if err == nil || !option.shouldRetry(err) {
			return err
		}

		// Mark as retry to force balancer to re-pick
		ctx = sctx.WithRetry(ctx)

		for i := 0; i < option.MaxAttempts; i++ {
			if !option.waitBackoff(ctx, i) {
				return err
			}
			err = invoker(ctx, method, req, reply, cc, opts...)
			if err == nil || !option.shouldRetry(err) {
				return err
			}
		}
		return err
	}
}

// NodeErrRetryStreamInterceptor retries stream creation on retriable errors
// This helps clients quickly retry when nodes are migrating
func NodeErrRetryStreamInterceptor(opts ...RetryOption) grpc.StreamClientInterceptor {
	var option RetryOption
	if len(opts) >= 1 {
		option = opts[0]
	} else {
		option = DefaultRetryOption()
	}

	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
		streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		// First attempt
		stream, err := streamer(ctx, desc, cc, method, opts...)
		if err == nil || !option.shouldRetry(err) {
			return stream, err
		}

		// Mark as retry to force balancer to re-pick
		ctx = sctx.WithRetry(ctx)

		for i := 0; i < option.MaxAttempts; i++ {
			if !option.waitBackoff(ctx, i) {
				return nil, err
			}
			stream, err = streamer(ctx, desc, cc, method, opts...)
			if err == nil || !option.shouldRetry(err) {
				return stream, err
			}
		}
		return stream, err
	}
}
