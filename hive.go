// Package hive provides a distributed RPC/Stream framework for stateful services.
//
// Hive solves the core problem of: how to provide consistent routing,
// serial execution, lifecycle management, and smooth migration for stateful
// objects (such as player data, battle rooms, IM sessions) in a distributed cluster.
//
// # Core Features
//
//   - Object Uniqueness: Guarantees at most one instance of the same object in the entire cluster
//     through consistent hashing + distributed lock
//   - Serial Execution: All tasks of the same object (RPC requests, Stream messages, Init,
//     Destroy, Tick) are executed serially without business-side locking
//   - Lifecycle Management: Automatic object creation, Tick, and destruction with customizable
//     WorkerManager for eviction strategies
//   - Smooth Migration: Automatic handling of stateful object destruction and reconstruction
//     during cluster scaling or node failures
//   - Stateful Stream: Long connections based on object/node for asynchronous messaging
//
// # Quick Start
//
// Server side:
//
//	// 1. Implement ObjectInitI and ObjectI
//	type MyObjectCreator struct{}
//	func (c *MyObjectCreator) InitObject(ns, key string) (core.ObjectI, error) {
//	    return &MyObject{...}, nil
//	}
//
//	// 2. Create Dispatcher with WorkerManagerCreator
//	// WorkerManagerCreator resolves circular dependency between Dispatcher and WorkerManager
//	wmCreator := func(factory core.ManagedObjectFactory) provider.WorkerManagerI {
//	    cfg := worker.DefaultConfig()
//	    cfg.ObjectFactory = factory
//	    cfg.TickDuration = time.Minute
//	    return worker.New(cfg)
//	}
//	d, _ := dispatcher.NewDispatcher(ctx,
//	    dispatcher.WithStateful(discovery, me, lock),
//	    dispatcher.WithWorkerManagerCreator(wmCreator),
//	    dispatcher.WithObjectInit(&MyObjectCreator{}),
//	)
//
//	// 3. Create gRPC Server with interceptor
//	server := grpc.NewServer(
//	    grpc.ChainUnaryInterceptor(
//	        server.ObjectDispatcherUnaryInterceptor(d),
//	    ),
//	)
//
// Client side:
//
//	// 1. Configure Dial Options
//	dialOpts := []grpc.DialOption{
//	    grpc.WithDefaultServiceConfig(
//	        fmt.Sprintf(`{"loadBalancingPolicy":"%v"}`, balancer.StatefulKetamaName),
//	    ),
//	    grpc.WithChainUnaryInterceptor(
//	        client.InjectMetadataUnaryInterceptor(),
//	        client.NodeErrRetryUnaryInterceptor(),
//	    ),
//	}
//
//	// 2. Make RPC calls with object key
//	ctx := sctx.WithObjectKey(ctx, "user-123")
//	resp, err := client.DoSomething(ctx, req)
//
// For more details, see the README.md and individual package documentation.
package hive

import (
	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/dispatcher"
)

// Re-export commonly used types for convenience
type (
	// ObjectI is the core object interface that users need to implement
	ObjectI = core.ObjectI

	// ObjectInitI is the object factory interface
	ObjectInitI = core.ObjectInitI

	// CloseReason indicates why an object is being closed
	CloseReason = core.CloseReason

	// StreamHandler handles messages for a single stream connection
	StreamHandler = core.StreamHandler

	// ObjectKey identifies an object
	ObjectKey = core.ObjectKey

	// Dispatcher is the central coordinator for the framework
	Dispatcher = dispatcher.Dispatcher
)

// Close reason constants
const (
	Migrating = core.Migrating
	IdleKick  = core.IdleKick
	ForceKill = core.ForceKill
	Shutdown  = core.Shutdown
)

// NewDispatcher creates a new Dispatcher with the given options
var NewDispatcher = dispatcher.NewDispatcher
