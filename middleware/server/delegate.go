// Package server provides the gRPC server-side interceptors that hand requests to a
// Hive Dispatcher.
//
// ObjectDispatcherUnaryInterceptor is the main one. For every delegated method it
// recovers panics, restores ns/routeKey/objectKey from incoming metadata, builds the
// core.ObjectKey and routes the call to the owning object. The handler then runs with
// the object attached to its context, retrievable via sctx.GetObject(ctx).
//
//	srv := grpc.NewServer(
//	    grpc.ChainUnaryInterceptor(server.ObjectDispatcherUnaryInterceptor(d)),
//	)
//
// # Three paths
//
//   - normal: the default. The call is enqueued with Dispatch and executed serially in
//     the object's worker goroutine; the interceptor waits for the result. When the
//     incoming context carries no deadline, DefaultTimeout (4s) is applied.
//   - bypass: selected when dispatcher.WithBypassMethod matches the full method name.
//     The handler runs immediately in the caller's goroutine via TryExecute, skipping
//     the queue. It only applies to an object that already exists; otherwise the call
//     falls through to the normal path.
//   - cast: selected when the method name ends with CastMethodSuffix ("GrpcCastMsg").
//     Fire-and-forget — the task is enqueued with a detached context and the RPC
//     returns core.ErrCast immediately after enqueue succeeds, without a deadline
//     being applied. Enqueue failures are returned to the caller as errors.
//
// A method is only delegated when dispatcher.WithDelegateMethod returns true (or was
// never set); everything else, and any request without a routeKey, goes straight to
// the original handler. Use ExtractMetadataUnaryInterceptor /
// ExtractMetadataStreamInterceptor when a method needs the routing values in its
// context but must not be delegated.
//
// # Constraints
//
//   - Bypass handlers run concurrently with the object's worker goroutine and must be
//     concurrency-safe on their own; prefer strictly read-only methods. Kill does
//     not wait for them: user Destroy may run during or before a handler finishes.
//   - Clients must treat core.ErrCast as success and never retry it.
//   - The client must send the routing metadata (see middleware/client), otherwise the
//     interceptor cannot tell which object owns the call.
package server

import (
	"context"
	"runtime/debug"
	"strings"
	"time"

	"github.com/legamerdc/hive/algo/utils/panicwrap"
	sctx "github.com/legamerdc/hive/context"
	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/dispatcher"
	"google.golang.org/grpc"
)

const (
	// CastMethodSuffix is the suffix for cast (fire-and-forget) methods
	CastMethodSuffix = "GrpcCastMsg"

	// DefaultTimeout is the default timeout for RPC calls without a deadline
	DefaultTimeout = 4 * time.Second
)

// ObjectDispatcherUnaryInterceptor intercepts unary RPC calls and delegates them to the dispatcher
func ObjectDispatcherUnaryInterceptor(d *dispatcher.Dispatcher) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler) (resp any, err error) {
		// Restore every exit, including paths with no object and dispatch errors.
		defer func() { err, _ = core.DecodeCloseObject(err) }()
		// Panic recovery
		defer recoverPanic(&resp, &err)

		// Check if this method should be delegated
		if !shouldDelegate(d, info.FullMethod) {
			return handler(ctx, req)
		}

		// Extract routing information from metadata
		ctx = sctx.ExtractFromMetadata(ctx)
		routeKey, objectKey := sctx.GetRouteAndObjectKey(ctx)
		if routeKey == "" {
			return handler(ctx, req)
		}

		// Build object key
		ns := sctx.GetNamespace(ctx)
		key := core.ObjectKey{
			Namespace: ns,
			RouteKey:  routeKey,
			ObjectKey: objectKey,
		}

		// Setup timeout
		// FullMethod is "/pkg.Service/Method"; the cast marker is a method-name
		// suffix, so match the suffix (not Contains, which would also match a
		// method that merely embeds the marker mid-name).
		isCast := strings.HasSuffix(info.FullMethod, CastMethodSuffix)
		if _, ok := ctx.Deadline(); !ok && !isCast {
			var cf context.CancelFunc
			ctx, cf = context.WithTimeout(ctx, DefaultTimeout)
			defer cf()
		}

		// Try bypass if applicable
		bypass := d.BypassMethod != nil && d.BypassMethod(info.FullMethod)
		if bypass {
			var bypassed bool
			resp, err, bypassed = tryBypass(ctx, d, key, req, handler)
			// If the handler ran, trust its result (incl. business error); only
			// fall through when bypass could not execute the object.
			if bypassed {
				return resp, err
			}
		}

		// Dispatch request
		if isCast {
			// Acknowledge cast only after the task has been accepted.
			if err := dispatchRequestCast(d, key, req, handler, &info.FullMethod); err != nil {
				return nil, err
			}
			return nil, core.ErrCast
		}
		return dispatchRequest(ctx, d, key, req, handler, &info.FullMethod)
	}
}

// recoverPanic recovers from panic and sets error
func recoverPanic(resp *any, err *error) {
	if e := recover(); e != nil {
		_ = debug.Stack()
		*resp = nil
		*err = core.ErrServerPanic
	}
}

// shouldDelegate checks if the method should be delegated
func shouldDelegate(d *dispatcher.Dispatcher, method string) bool {
	if d.DelegateMethod == nil {
		return true
	}
	return d.DelegateMethod(method)
}

// tryBypass attempts to execute the request immediately via bypass.
//
// bypassed reports whether the handler ran:
//   - true:  (resp, handlerErr) is the handler's real result; caller must return
//     it as-is and must NOT re-dispatch.
//   - false: the object was not executable (ErrObjectNotExist); caller should
//     fall through to normal dispatch.
func tryBypass(ctx context.Context, d *dispatcher.Dispatcher, key core.ObjectKey,
	req any, handler grpc.UnaryHandler) (resp any, handlerErr error, bypassed bool) {
	err := d.TryExecute(key, func(obj core.WrapObject, taskErr error) {
		if taskErr != nil {
			handlerErr = taskErr
			return
		}
		taskCtx := sctx.AttachObject(ctx, obj.Object())
		resp, handlerErr = handler(taskCtx, req)
		handlerErr = decodeObjectResult(obj, handlerErr)
	})

	// TryExecute only ever returns nil or ErrObjectNotExist.
	if err != nil {
		return nil, err, false
	}
	return resp, handlerErr, true
}

// dispatchRequest dispatches the request to the object's worker and waits for result
func dispatchRequest(ctx context.Context, d *dispatcher.Dispatcher, key core.ObjectKey,
	req any, handler grpc.UnaryHandler, method *string) (any, error) {
	resultCh := make(chan rpcResult, 1)

	// Wrap task with halting check to centralize the halting detection logic
	task := dispatcher.WrapTaskWithHaltingCheck(func(obj core.WrapObject, taskErr error) {
		if taskErr != nil {
			resultCh <- rpcResult{err: taskErr}
			return
		}
		if mo, ok := obj.(*dispatcher.ManagedObject); ok {
			mo.SetActivity(core.ActivityRPC, method, 0)
			defer mo.ClearActivity()
		}

		// Check context deadline
		if ctx.Err() != nil {
			resultCh <- rpcResult{err: ctx.Err()}
			return
		}

		// Execute handler with object attached to context
		handlerCtx := sctx.AttachObject(ctx, obj.Object())

		var (
			resp any
			err  error
		)
		if e := panicwrap.Do(func() {
			resp, err = handler(handlerCtx, req)
		}); e != nil {
			err = core.ErrServerPanic
		}
		err = decodeObjectResult(obj, err)
		resultCh <- rpcResult{resp: resp, err: err}
	})

	if err := d.Dispatch(key, task); err != nil {
		return nil, err
	}

	// Wait for result
	return waitResult(ctx, resultCh)
}

// dispatchRequestCast dispatches a cast (fire-and-forget) request to the object's worker
// Cast methods return immediately without waiting for the task to complete
func dispatchRequestCast(d *dispatcher.Dispatcher, key core.ObjectKey,
	req any, handler grpc.UnaryHandler, method *string) error {
	// Use a detached context to avoid cancellation when the RPC returns immediately
	// Cast is fire-and-forget, so we don't want the task to be aborted
	taskCtx := context.Background()

	return d.Dispatch(key, dispatcher.WrapTaskWithHaltingCheck(func(obj core.WrapObject, taskErr error) {
		if taskErr != nil {
			// For cast, we don't report errors back to client
			return
		}
		if mo, ok := obj.(*dispatcher.ManagedObject); ok {
			mo.SetActivity(core.ActivityCast, method, 0)
			defer mo.ClearActivity()
		}

		// Execute handler with object attached to context
		handlerCtx := sctx.AttachObject(taskCtx, obj.Object())
		_, err := handler(handlerCtx, req)
		_ = decodeObjectResult(obj, err)
	}))
}

// decodeObjectResult binds a close request to the object that ran this handler,
// including when its caller has already timed out or the object was killed.
func decodeObjectResult(obj core.WrapObject, err error) error {
	if result, ok := core.DecodeCloseObject(err); ok {
		if mo, ok := obj.(*dispatcher.ManagedObject); ok {
			mo.RequestClose(core.Requested)
		}
		return result
	}
	return err
}

// rpcResult holds the response and error from RPC handler
type rpcResult struct {
	resp any
	err  error
}

// waitResult waits for the task result or context timeout
func waitResult(ctx context.Context, resultCh <-chan rpcResult) (any, error) {
	select {
	case <-ctx.Done():
		return nil, core.ErrRPCCallTimeout
	case result := <-resultCh:
		return result.resp, result.err
	}
}
