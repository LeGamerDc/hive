package balancer

import (
	"errors"
	"fmt"

	"github.com/legamerdc/hive/algo/job/last"
	"google.golang.org/grpc/attributes"
	"google.golang.org/grpc/balancer"
	"google.golang.org/grpc/balancer/base"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/resolver"
)

// NewBalancerBuilder creates a new balancer builder
// This is the core factory function for creating custom balancers
func NewBalancerBuilder(name string, pb PickerBuilderInit, config Config) balancer.Builder {
	return &xBuilder{
		name:              name,
		pickerBuilderInit: pb,
		config:            config,
	}
}

// xBuilder implements balancer.Builder
// It creates xBalancer instances with the configured picker builder
//
// Design rationale:
// - Supports PickerBuilderInit for sharing data between Pickers (e.g., cache)
// - Lazy connection: only connects to addresses that are actually picked
// - xSubConn is used to pass BalancerAttributes updates (see grpc issue #7124)
type xBuilder struct {
	name              string
	pickerBuilderInit PickerBuilderInit
	config            Config
}

// Build creates a new xBalancer for the client connection
func (b *xBuilder) Build(cc balancer.ClientConn, opts balancer.BuildOptions) balancer.Balancer {
	return &xBalancer{
		cc:            cc,
		pickerBuilder: b.pickerBuilderInit.Init(),
		subConns:      resolver.NewAddressMapV2[*xSubConn](),
		scStates:      make(map[balancer.SubConn]connectivity.State),
		config:        b.config,
		doLast:        last.NewVip(),
	}
}

// Name returns the balancer name
func (b *xBuilder) Name() string {
	return b.name
}

// xSubConn wraps a sub-connection with its balancer attributes
// This allows updating attributes without recreating the connection
// See: https://github.com/grpc/grpc-go/issues/7124
type xSubConn struct {
	SubConn            balancer.SubConn
	BalancerAttributes *attributes.Attributes
}

// xBalancer implements balancer.Balancer
// Key features:
// - Manages sub-connections for each address
// - Supports lazy connection (only connects when picked)
// - Uses VipLast to debounce picker updates
type xBalancer struct {
	cc            balancer.ClientConn
	pickerBuilder PickerBuilder

	state connectivity.State

	subConns *resolver.AddressMapV2[*xSubConn]
	scStates map[balancer.SubConn]connectivity.State
	config   Config
	doLast   *last.VipLast

	resolverErr error
	connErr     error
}

// UpdateClientConnState handles resolver state updates
// It creates/removes sub-connections as needed
func (b *xBalancer) UpdateClientConnState(s balancer.ClientConnState) error {
	b.resolverErr = nil
	addrSet := resolver.NewAddressMapV2[*xSubConn]()

	// Add new addresses
	for _, a := range s.ResolverState.Addresses {
		addrSet.Set(a, nil)
		if sci, ok := b.subConns.Get(a); !ok {
			// New address: create sub-connection but don't connect yet (lazy)
			//nolint:staticcheck // resolver.Address.BalancerAttributes 已废弃，gRPC 暂无等价替代
			sc, err := b.cc.NewSubConn([]resolver.Address{a},
				balancer.NewSubConnOptions{HealthCheckEnabled: b.config.HealthCheck})
			if err != nil {
				continue
			}
			//nolint:staticcheck // resolver.Address.BalancerAttributes 已废弃，gRPC 暂无等价替代
			b.subConns.Set(a, &xSubConn{SubConn: sc, BalancerAttributes: a.BalancerAttributes})
			b.scStates[sc] = connectivity.Idle
		} else {
			// Existing address: update attributes
			//nolint:staticcheck // resolver.Address.BalancerAttributes 已废弃，gRPC 暂无等价替代
			sci.BalancerAttributes = a.BalancerAttributes
		}
	}

	// Remove old addresses
	for _, a := range b.subConns.Keys() {
		sc, _ := b.subConns.Get(a)
		if _, ok := addrSet.Get(a); !ok {
			sc.SubConn.Shutdown()
			b.subConns.Delete(a)
		}
	}

	cb, _ := takeCb(s.ResolverState.Attributes)
	if len(s.ResolverState.Addresses) == 0 {
		b.resolverError(cb, errors.New("produce zero addresses"))
		return balancer.ErrBadResolverState
	}

	b.state = b.setState()
	b.regeneratePicker(cb)
	return nil
}

func (b *xBalancer) resolverError(cb func(), err error) {
	b.resolverErr = err
	if b.subConns.Len() == 0 {
		b.state = connectivity.TransientFailure
	}
	if b.state != connectivity.TransientFailure {
		return
	}
	b.regeneratePicker(cb)
}

// ResolverError handles resolver errors
func (b *xBalancer) ResolverError(err error) {
	b.resolverError(nil, err)
}

// UpdateSubConnState handles sub-connection state changes
func (b *xBalancer) UpdateSubConnState(sc balancer.SubConn, state balancer.SubConnState) {
	s := state.ConnectivityState
	_, ok := b.scStates[sc]
	if !ok {
		return
	}
	b.scStates[sc] = s
	switch s {
	case connectivity.Shutdown:
		delete(b.scStates, sc)
	case connectivity.TransientFailure:
		b.connErr = state.ConnectionError
	default:
	}
	b.state = b.setState()
	b.regeneratePicker(nil)
}

// regeneratePicker rebuilds the picker with current state
// Uses VipLast to debounce rapid updates
func (b *xBalancer) regeneratePicker(cb func()) {
	if b.state == connectivity.TransientFailure {
		picker := base.NewErrPicker(b.mergeError())
		f := func() {
			b.cc.UpdateState(balancer.State{
				ConnectivityState: connectivity.TransientFailure,
				Picker:            picker,
			})
			if cb != nil {
				cb()
			}
		}
		if cb != nil {
			b.doLast.DoVip(f)
		} else {
			b.doLast.Do(f)
		}
		return
	}

	scs := make(map[balancer.SubConn]SubConnInfo)
	for _, addr := range b.subConns.Keys() {
		sc, _ := b.subConns.Get(addr)
		if st, ok := b.scStates[sc.SubConn]; ok {
			//nolint:staticcheck // resolver.Address.BalancerAttributes 已废弃，gRPC 暂无等价替代
			addr.BalancerAttributes = sc.BalancerAttributes
			scs[sc.SubConn] = SubConnInfo{
				Address: addr,
				State:   st,
			}
		}
	}

	state := b.state
	f := func() {
		picker := b.pickerBuilder.Build(PickerBuildInfo{SCs: scs})
		b.cc.UpdateState(balancer.State{
			ConnectivityState: state,
			Picker:            picker,
		})
		if cb != nil {
			cb()
		}
	}
	if cb != nil {
		b.doLast.DoVip(f)
	} else {
		b.doLast.Do(f)
	}
}

func (b *xBalancer) setState() connectivity.State {
	for _, s := range b.scStates {
		if s != connectivity.TransientFailure {
			return connectivity.Ready
		}
	}
	return connectivity.TransientFailure
}

func (b *xBalancer) mergeError() error {
	if b.connErr == nil {
		return fmt.Errorf("last resolver error: %w", b.resolverErr)
	}
	if b.resolverErr == nil {
		return fmt.Errorf("last connection error: %w", b.connErr)
	}
	return fmt.Errorf("last connection error: %w; last resolver error: %w", b.connErr, b.resolverErr)
}

// Close is called when the balancer is closed
func (b *xBalancer) Close() {
	// Close the picker builder if it implements io.Closer
	if closer, ok := b.pickerBuilder.(interface{ Close() }); ok {
		closer.Close()
	}
}

// ExitIdle is called when the balancer should exit idle state
func (b *xBalancer) ExitIdle() {}
