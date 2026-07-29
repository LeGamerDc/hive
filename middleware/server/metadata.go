package server

import (
	"context"

	sctx "github.com/legamerdc/hive/context"
	"google.golang.org/grpc"
)

// ExtractMetadataUnaryInterceptor extracts routing information from gRPC metadata
// This is a lightweight interceptor that only does metadata extraction
// Use this when you need fine-grained control over request handling
func ExtractMetadataUnaryInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler) (any, error) {
		ctx = sctx.ExtractFromMetadata(ctx)
		return handler(ctx, req)
	}
}

type metadataWrappedStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (w *metadataWrappedStream) Context() context.Context {
	return w.ctx
}

// ExtractMetadataStreamInterceptor extracts routing information from gRPC metadata for streaming RPCs
// Similar to ExtractMetadataUnaryInterceptor but for streams
// this is for grpc stream, not for hive stream.
// (hive stream already handle metadata extraction in stream/server.go)
func ExtractMetadataStreamInterceptor() grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo,
		handler grpc.StreamHandler) error {
		ctx := sctx.ExtractFromMetadata(ss.Context())
		return handler(srv, &metadataWrappedStream{ServerStream: ss, ctx: ctx})
	}
}
