// Package client provides the gRPC client-side interceptors required to talk to a
// Hive server: namespace attachment, routing metadata injection and retry on node
// migration.
//
// # Recommended chain order
//
// Interceptors run in the order they are chained, so routing values must be written
// into the context before they are serialized, and the retry wrapper must sit outside
// the invoker it retries:
//
//	grpc.WithChainUnaryInterceptor(
//	    client.AttachNsUnaryInterceptor("game"),   // write ns into the context
//	    client.InjectMetadataUnaryInterceptor(),   // context values -> outgoing metadata
//	    client.NodeErrRetryUnaryInterceptor(),     // retry, re-running the two above
//	)
//
// Why that order:
//
//   - AttachNs must precede Inject, otherwise the namespace is not in the context yet
//     when the metadata is built.
//   - Inject must precede NodeErrRetry so every retry attempt carries complete routing
//     metadata.
//   - NodeErrRetry is innermost: it marks the context with WithRetry so the stateful
//     balancer bypasses its object-to-node cache and re-picks a node, which is exactly
//     what a migrated object needs.
//
// The stream variants (InjectMetadataStreamInterceptor, NodeErrRetryStreamInterceptor)
// follow the same order and are chained with grpc.WithChainStreamInterceptor.
//
// # Constraints
//
//   - The caller still has to set the routing key per request, e.g.
//     ctx = sctx.WithObjectKey(ctx, "user-123").
//   - NodeErrRetry retries codes.Unavailable only when the error carries Hive's retry
//     detail; add status-code-wide behavior via RetryOption.RetryStatusCodes. Additional
//     status-code retries are not idempotency-aware, so only enable them for methods that
//     tolerate re-execution.
//   - Retrying is pointless without the stateful balancer configured
//     (balancer.StatefulKetamaName).
package client

import (
	"context"

	sctx "github.com/legamerdc/hive/context"
	"google.golang.org/grpc"
)

// InjectMetadataUnaryInterceptor injects context values into gRPC metadata
// This should be used on the client side before making RPC calls
func InjectMetadataUnaryInterceptor() grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		// Inject context values into metadata
		ctx = sctx.InjectToMetadata(ctx)
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

// InjectMetadataStreamInterceptor injects context values into gRPC metadata for stream calls
func InjectMetadataStreamInterceptor() grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
		streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		// Inject context values into metadata
		ctx = sctx.InjectToMetadata(ctx)
		return streamer(ctx, desc, cc, method, opts...)
	}
}

// AttachNsUnaryInterceptor attaches a fixed namespace to all requests
// This is useful when all requests from a client should use the same namespace
func AttachNsUnaryInterceptor(ns string) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		ctx = sctx.WithNamespace(ctx, ns)
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}
