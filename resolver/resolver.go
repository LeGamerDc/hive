// Package resolver provides a gRPC resolver that feeds a provider.NodeDiscoveryI
// node list into gRPC, attaching each provider.NodeEntryI to its address via
// BalancerAttributes so pickers can read node metadata.
//
// # Usage
//
// Register the builder once, then dial with the "hive" scheme:
//
//	resolver.Register(discovery)
//
//	conn, err := grpc.NewClient("hive:///my-service",
//	    grpc.WithTransportCredentials(insecure.NewCredentials()),
//	    grpc.WithDefaultServiceConfig(
//	        fmt.Sprintf(`{"loadBalancingPolicy":%q}`, balancer.StatefulKetamaName)),
//	)
//
// # Target format
//
// The scheme must be "hive" (the Scheme constant). Everything after "hive:///"
// is IGNORED: the node list comes entirely from the injected NodeDiscoveryI, so
// the endpoint is only a label. Any non-empty value works.
//
// # Notes
//
//   - Build calls discovery.Copy(), so every ClientConn gets its own watch and
//     closing one connection does not stop the others.
//   - The callback passed to NewBuilderWithCallback / RegisterWithCallback runs
//     after a node snapshot is published by the balancer and MUST be non-blocking.
//     Intermediate snapshots and their callbacks may be coalesced.
package resolver

import (
	"context"
	"fmt"

	"github.com/legamerdc/hive/algo/utils/panicwrap"
	"github.com/legamerdc/hive/balancer"
	"github.com/legamerdc/hive/logger"
	"github.com/legamerdc/hive/provider"

	"go.uber.org/zap"
	"google.golang.org/grpc/attributes"
	"google.golang.org/grpc/resolver"
)

const (
	// Scheme is the resolver scheme for hive services
	Scheme = "hive"
)

// Builder implements resolver.Builder
type Builder struct {
	discovery    provider.NodeDiscoveryI
	hostUpdateCb func([]provider.NodeEntryI)
}

// NewBuilder creates a new resolver Builder
func NewBuilder(discovery provider.NodeDiscoveryI) *Builder {
	return &Builder{
		discovery: discovery,
	}
}

// NewBuilderWithCallback creates a new resolver Builder with a callback
// that runs after the balancer publishes a snapshot. Intermediate updates may
// be coalesced; this is not an event log. The callback must be non-blocking and
// must not modify the supplied nodes.
func NewBuilderWithCallback(discovery provider.NodeDiscoveryI, cb func([]provider.NodeEntryI)) *Builder {
	return &Builder{
		discovery:    discovery,
		hostUpdateCb: cb,
	}
}

// Build implements resolver.Builder
func (b *Builder) Build(target resolver.Target, cc resolver.ClientConn,
	opts resolver.BuildOptions,
) (resolver.Resolver, error) {
	ctx, cancel := context.WithCancel(context.Background())

	r := &Resolver{
		cc:           cc,
		discovery:    b.discovery.Copy(),
		stop:         cancel,
		hostUpdateCb: b.hostUpdateCb,
	}

	if err := r.start(ctx); err != nil {
		cancel()
		return nil, err
	}

	return r, nil
}

// Scheme implements resolver.Builder
func (b *Builder) Scheme() string {
	return Scheme
}

// Resolver implements resolver.Resolver
type Resolver struct {
	cc           resolver.ClientConn
	discovery    provider.NodeDiscoveryI
	stop         context.CancelFunc
	hostUpdateCb func([]provider.NodeEntryI)
}

// ResolveNow implements resolver.Resolver
// This is a no-op as we rely on watch events for updates
func (r *Resolver) ResolveNow(options resolver.ResolveNowOptions) {}

// Close implements resolver.Resolver
func (r *Resolver) Close() {
	logger.Info("resolver closed")
	r.stop()
	r.discovery.Stop()
}

// start begins watching for node updates
func (r *Resolver) start(ctx context.Context) error {
	nodes, updateCh, err := r.discovery.Watch(ctx)
	if err != nil {
		return fmt.Errorf("resolver: failed to watch discovery: %w", err)
	}

	logger.Info("resolver started watching discovery")

	// Initial update
	r.syncResolve(nodes)

	// Watch for updates
	go r.watchLoop(ctx, updateCh)

	return nil
}

// watchLoop watches for node updates and syncs them to gRPC
func (r *Resolver) watchLoop(ctx context.Context, updateCh <-chan []provider.NodeEntryI) {
	defer logger.Info("resolver watch loop exited")

	for {
		select {
		case <-ctx.Done():
			return
		case nodes, ok := <-updateCh:
			if !ok {
				return
			}
			r.syncResolve(nodes)
		}
	}
}

// syncResolve updates the gRPC client connection with the new addresses
func (r *Resolver) syncResolve(nodes []provider.NodeEntryI) {
	addrs := make([]resolver.Address, 0, len(nodes))
	for _, node := range nodes {
		addrs = append(addrs, resolver.Address{
			Addr:               node.GrpcAddr(),
			BalancerAttributes: balancer.NewNodeAttributes(node),
		})
	}

	logger.Info("resolver updating addresses", zap.Int("count", len(addrs)))

	var at *attributes.Attributes
	if r.hostUpdateCb != nil {
		at = balancer.NewCallbackAttributes(func() {
			_ = panicwrap.Do1(r.hostUpdateCb, nodes)
		})
	}

	_ = r.cc.UpdateState(resolver.State{Addresses: addrs, Attributes: at})
}

// Register registers the resolver builder with gRPC
func Register(discovery provider.NodeDiscoveryI) {
	resolver.Register(NewBuilder(discovery))
}

// RegisterWithCallback registers the resolver builder with a callback
func RegisterWithCallback(discovery provider.NodeDiscoveryI, cb func([]provider.NodeEntryI)) {
	resolver.Register(NewBuilderWithCallback(discovery, cb))
}
