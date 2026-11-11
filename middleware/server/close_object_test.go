package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	sctx "github.com/legamerdc/hive/context"
	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/dispatcher"
	"github.com/legamerdc/hive/provider"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func TestCloseObjectAllInterceptorRoutes(t *testing.T) {
	for _, route := range []string{"rpc", "cast", "bypass", "bypass fallback", "not delegated", "no route key", "dispatch failure", "cast dispatch failure"} {
		for _, result := range []error{nil, core.ErrRetry, errors.New("business failure")} {
			t.Run(fmt.Sprintf("%s/%v", route, result), func(t *testing.T) {
				d, wm := createTestDispatcher(t)
				key := core.ObjectKey{RouteKey: "object", ObjectKey: "object"}
				mo := dispatcher.NewManagedObject(key, d)
				require.NoError(t, mo.Init())
				wm.addObject(key, mo)
				ctx := sctx.WithObjectKey(t.Context(), key.ObjectKey)
				info := &grpc.UnaryServerInfo{FullMethod: "/test.Service/Method"}
				wantKind := core.ActivityRPC
				wantClose, handlerRan, called := true, true, false
				wantErr := result
				switch route {
				case "cast", "cast dispatch failure":
					info.FullMethod += CastMethodSuffix
					wantKind = core.ActivityCast
					wantErr = core.ErrCast
				case "bypass", "bypass fallback":
					d.BypassMethod = func(string) bool { return true }
					if route == "bypass" {
						wantKind = core.ActivityNone
					} else {
						wm.executeErr = core.ErrObjectNotExist
					}
				case "not delegated":
					d.DelegateMethod = func(string) bool { return false }
					wantClose, wantKind = false, core.ActivityNone
				case "no route key":
					ctx = t.Context()
					wantClose, wantKind = false, core.ActivityNone
				}
				if route == "dispatch failure" || route == "cast dispatch failure" {
					wm.dispatchErr = core.CloseObject(result)
					wantClose, handlerRan, wantErr = false, false, result
				}
				response := &struct{ Value string }{"response"}
				resp, err := ObjectDispatcherUnaryInterceptor(d)(ctx, nil, info, func(context.Context, any) (any, error) {
					called = true
					activity := mo.Activity()
					require.Equal(t, wantKind, activity.Kind)
					if wantKind != core.ActivityNone {
						require.Equal(t, info.FullMethod, activity.Name)
					}
					return response, core.CloseObject(result)
				})
				require.Equal(t, handlerRan, called)
				if wantErr == nil {
					require.NoError(t, err)
				} else {
					require.Same(t, wantErr, err)
				}
				if route == "cast" || !handlerRan {
					require.Nil(t, resp)
				} else {
					require.Same(t, response, resp)
				}
				reason, requested := mo.CloseRequested()
				require.Equal(t, wantClose, requested)
				if requested {
					require.Equal(t, core.Requested, reason)
				}
				require.Empty(t, mo.Activity())
			})
		}
	}
}

func TestCloseObjectWrappingAndRewriting(t *testing.T) {
	for _, rewrite := range []bool{false, true} {
		t.Run(fmt.Sprint(rewrite), func(t *testing.T) {
			d, wm := createTestDispatcher(t)
			key := core.ObjectKey{ObjectKey: "object", RouteKey: "object"}
			info := &grpc.UnaryServerInfo{FullMethod: "/test.Service/Method"}
			_, err := ObjectDispatcherUnaryInterceptor(d)(sctx.WithObjectKey(t.Context(), key.ObjectKey), nil, info,
				func(context.Context, any) (any, error) {
					mark := core.CloseObject(nil)
					if rewrite {
						return nil, status.Error(status.Code(mark), mark.Error())
					}
					return nil, fmt.Errorf("interceptor: %w", mark)
				})
			_, requested := wm.objects[key.WorkerKey()].CloseRequested()
			require.Equal(t, !rewrite, requested)
			if rewrite {
				require.Equal(t, codes.Unknown, status.Code(err))
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestRPCCastActivityClearedAfterPanicAndTaskError(t *testing.T) {
	for _, cast := range []bool{false, true} {
		t.Run(fmt.Sprint(cast), func(t *testing.T) {
			d, wm := createTestDispatcher(t)
			key := core.ObjectKey{ObjectKey: "object", RouteKey: "object"}
			info := &grpc.UnaryServerInfo{FullMethod: "/test.Service/Method"}
			if cast {
				info.FullMethod += CastMethodSuffix
			}
			_, err := ObjectDispatcherUnaryInterceptor(d)(sctx.WithObjectKey(t.Context(), key.ObjectKey), nil, info,
				func(context.Context, any) (any, error) { panic("handler") })
			require.ErrorIs(t, err, core.ErrServerPanic)
			require.Empty(t, wm.objects[key.WorkerKey()].Activity())

			// Init failure calls the queued wrapper with obj == nil, err != nil.
			d2, _ := createTestDispatcher(t, dispatcher.WithObjectInit(&mockObjectInit{initErr: core.ErrRetry}))
			_, err = ObjectDispatcherUnaryInterceptor(d2)(sctx.WithObjectKey(t.Context(), key.ObjectKey), nil, info,
				func(context.Context, any) (any, error) { t.Error("handler must not run"); return nil, nil })
			if cast {
				require.ErrorIs(t, err, core.ErrCast)
			} else {
				require.ErrorIs(t, err, core.ErrRetry)
			}
		})
	}
}

func TestBypassDoesNotReadHaltingOrChangeActivity(t *testing.T) {
	d, wm := createTestDispatcher(t, dispatcher.WithBypassMethod(func(string) bool { return true }))
	key := core.ObjectKey{ObjectKey: "object", RouteKey: "object"}
	mo := dispatcher.NewManagedObject(key, d)
	require.NoError(t, mo.Init())
	wm.addObject(key, mo)
	name := "/worker/active"
	mo.SetActivity(core.ActivityRPC, &name, 0)
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() { <-start; <-mo.BeginDestroy(t.Context()) })
	for range 4 {
		wg.Go(func() {
			<-start
			for range 100 {
				_, err := ObjectDispatcherUnaryInterceptor(d)(sctx.WithObjectKey(t.Context(), key.ObjectKey), nil,
					&grpc.UnaryServerInfo{FullMethod: "/test.Service/Bypass"}, func(context.Context, any) (any, error) {
						return nil, core.CloseObject(nil)
					})
				if err != nil {
					t.Errorf("admitted bypass should finish even while halting: %v", err)
				}
			}
		})
	}
	close(start)
	wg.Wait()
	require.Equal(t, core.Activity{Kind: core.ActivityRPC, Name: name}, mo.Activity())
	reason, requested := mo.CloseRequested()
	require.True(t, requested)
	require.Equal(t, core.Requested, reason)
}

func TestBypassPanicPreservesCloseRequest(t *testing.T) {
	d, wm := createTestDispatcher(t, dispatcher.WithBypassMethod(func(string) bool { return true }))
	key := core.ObjectKey{ObjectKey: "object", RouteKey: "object"}
	mo := dispatcher.NewManagedObject(key, d)
	require.NoError(t, mo.Init())
	wm.addObject(key, mo)
	_, err := ObjectDispatcherUnaryInterceptor(d)(sctx.WithObjectKey(t.Context(), key.ObjectKey), nil,
		&grpc.UnaryServerInfo{FullMethod: "/test.Service/Bypass"}, func(context.Context, any) (any, error) {
			mo.RequestClose(core.Requested)
			panic("after requesting close")
		})
	require.ErrorIs(t, err, core.ErrServerPanic)
	reason, requested := mo.CloseRequested()
	require.True(t, requested)
	require.Equal(t, core.Requested, reason)
	require.Empty(t, mo.Activity())
}

type capturedTaskManager struct {
	*mockWorkerManager
	tasks chan core.Task
}

func (m *capturedTaskManager) Dispatch(_ core.ObjectKey, task core.Task) error {
	m.tasks <- task
	return nil
}

func TestRPCTimeoutStillRequestsClose(t *testing.T) {
	var wm *capturedTaskManager
	d, err := dispatcher.NewDispatcher(t.Context(), dispatcher.WithObjectInit(&mockObjectInit{}),
		dispatcher.WithWorkerManagerCreator(func(f core.ManagedObjectFactory) provider.WorkerManagerI {
			wm = &capturedTaskManager{mockWorkerManager: newMockWorkerManager(f), tasks: make(chan core.Task, 1)}
			return wm
		}))
	require.NoError(t, err)
	t.Cleanup(d.Close)
	key := core.ObjectKey{ObjectKey: "object", RouteKey: "object"}
	mo := dispatcher.NewManagedObject(key, d)
	require.NoError(t, mo.Init())
	ctx, cancel := context.WithTimeout(sctx.WithObjectKey(t.Context(), key.ObjectKey), 5*time.Second)
	defer cancel()
	entered, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	returned := make(chan error, 1)
	go func() {
		_, callErr := ObjectDispatcherUnaryInterceptor(d)(ctx, nil, &grpc.UnaryServerInfo{FullMethod: "/test.Service/Method"},
			func(context.Context, any) (any, error) { close(entered); <-release; return nil, core.CloseObject(nil) })
		returned <- callErr
	}()
	task := <-wm.tasks
	go func() { defer close(finished); task(mo, nil) }()
	<-entered
	cancel()
	require.ErrorIs(t, <-returned, core.ErrRPCCallTimeout)
	close(release)
	<-finished
	reason, requested := mo.CloseRequested()
	require.True(t, requested)
	require.Equal(t, core.Requested, reason)
	require.Empty(t, mo.Activity())
}

func TestCastRejectedOnDispatchDuringHalting(t *testing.T) {
	d, wm := createTestDispatcher(t)
	wm.dispatchErr = core.ErrHalting // Closing admission is enforced by WorkerManager.
	_, err := ObjectDispatcherUnaryInterceptor(d)(sctx.WithObjectKey(t.Context(), "object"), nil,
		&grpc.UnaryServerInfo{FullMethod: "/test.Service/" + CastMethodSuffix}, func(context.Context, any) (any, error) {
			t.Error("rejected cast must not execute")
			return nil, nil
		})
	require.ErrorIs(t, err, core.ErrHalting)
}

func TestCastQueuedBeforeHaltingIsStillAcknowledged(t *testing.T) {
	var wm *capturedTaskManager
	d, err := dispatcher.NewDispatcher(t.Context(), dispatcher.WithObjectInit(&mockObjectInit{}),
		dispatcher.WithWorkerManagerCreator(func(f core.ManagedObjectFactory) provider.WorkerManagerI {
			wm = &capturedTaskManager{mockWorkerManager: newMockWorkerManager(f), tasks: make(chan core.Task, 1)}
			return wm
		}))
	require.NoError(t, err)
	t.Cleanup(d.Close)
	key := core.ObjectKey{ObjectKey: "object", RouteKey: "object"}
	mo := dispatcher.NewManagedObject(key, d)
	require.NoError(t, mo.Init())
	_, err = ObjectDispatcherUnaryInterceptor(d)(sctx.WithObjectKey(t.Context(), key.ObjectKey), nil,
		&grpc.UnaryServerInfo{FullMethod: "/test.Service/" + CastMethodSuffix}, func(context.Context, any) (any, error) {
			t.Error("queued cast must be skipped if execution starts during halting")
			return nil, core.CloseObject(nil)
		})
	require.ErrorIs(t, err, core.ErrCast)
	<-mo.BeginDestroy(t.Context())
	(<-wm.tasks)(mo, nil)
	_, requested := mo.CloseRequested()
	require.False(t, requested)
	require.Empty(t, mo.Activity())
}

type healthHandler struct {
	grpc_health_v1.UnimplementedHealthServer
	err error
}

func (s *healthHandler) Check(context.Context, *grpc_health_v1.HealthCheckRequest) (*grpc_health_v1.HealthCheckResponse, error) {
	return &grpc_health_v1.HealthCheckResponse{Status: grpc_health_v1.HealthCheckResponse_SERVING}, core.CloseObject(s.err)
}

func TestCloseObjectGRPCNoCascade(t *testing.T) {
	for _, result := range []error{nil, core.ErrRetry} {
		t.Run(fmt.Sprint(result), func(t *testing.T) {
			downstream, downWM := createTestDispatcher(t)
			lis := bufconn.Listen(1 << 20)
			srv := grpc.NewServer(grpc.UnaryInterceptor(ObjectDispatcherUnaryInterceptor(downstream)))
			grpc_health_v1.RegisterHealthServer(srv, &healthHandler{err: result})
			go func() { _ = srv.Serve(lis) }()
			t.Cleanup(srv.Stop)
			conn, err := grpc.NewClient("passthrough:///test", grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }))
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })
			client := grpc_health_v1.NewHealthClient(conn)
			upstream, upWM := createTestDispatcher(t)
			ctx := sctx.WithObjectKey(t.Context(), "object")
			resp, err := ObjectDispatcherUnaryInterceptor(upstream)(ctx, nil, &grpc.UnaryServerInfo{FullMethod: "/upstream/Method"},
				func(ctx context.Context, _ any) (any, error) {
					return client.Check(sctx.InjectToMetadata(ctx), &grpc_health_v1.HealthCheckRequest{})
				})
			require.Equal(t, status.Convert(result).Proto(), status.Convert(err).Proto())
			if result == nil {
				require.Equal(t, grpc_health_v1.HealthCheckResponse_SERVING, resp.(*grpc_health_v1.HealthCheckResponse).Status)
			}
			key := core.ObjectKey{ObjectKey: "object"}.WorkerKey()
			downWM.mu.RLock()
			_, downClose := downWM.objects[key].CloseRequested()
			downWM.mu.RUnlock()
			require.True(t, downClose)
			_, upClose := upWM.objects[key].CloseRequested()
			require.False(t, upClose)
		})
	}
}

func BenchmarkRPCActivity(b *testing.B) {
	info := &grpc.UnaryServerInfo{FullMethod: "/test.Service/Method"}
	mo := new(dispatcher.ManagedObject)
	task := func() {
		mo.SetActivity(core.ActivityRPC, &info.FullMethod, 0)
		defer mo.ClearActivity()
	}
	b.ReportAllocs()
	for b.Loop() {
		task()
	}
}
