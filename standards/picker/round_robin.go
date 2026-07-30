// Package picker provides standard gRPC load balancer picker implementations.
package picker

import (
	"sync/atomic"

	"github.com/legamerdc/hive/balancer"
	grpcbalancer "google.golang.org/grpc/balancer"
	"google.golang.org/grpc/balancer/base"
)

// RoundRobinName is the name of the round robin balancer
const RoundRobinName = "x_round_robin"

func init() {
	grpcbalancer.Register(balancer.NewBalancerBuilder(RoundRobinName,
		&roundRobinPickerBuilderInit{}, balancer.Config{HealthCheck: true}))
}

// roundRobinPickerBuilderInit implements balancer.PickerBuilderInit
type roundRobinPickerBuilderInit struct{}

func (r *roundRobinPickerBuilderInit) Init() balancer.PickerBuilder {
	return &roundRobinPickerBuilder{}
}

// roundRobinPickerBuilder implements balancer.PickerBuilder
type roundRobinPickerBuilder struct{}

func (r *roundRobinPickerBuilder) Build(info balancer.PickerBuildInfo) grpcbalancer.Picker {
	if len(info.SCs) == 0 {
		return base.NewErrPicker(grpcbalancer.ErrNoSubConnAvailable)
	}

	hostIDs := make(hostIDPicker)
	var scs []*pickerHostConn
	for subConn, connInfo := range info.SCs {
		//nolint:staticcheck // resolver.Address.BalancerAttributes 已废弃，gRPC 暂无等价替代
		host := balancer.GetAttributeHost(connInfo.Address.BalancerAttributes)
		if host == nil {
			continue
		}
		if host.IsMigrating() {
			continue
		}
		hc := &pickerHostConn{
			host: host,
			conn: &pickerConn{conn: subConn, state: connInfo.State},
		}
		hostIDs.add(hc)
		scs = append(scs, hc)
	}

	if len(scs) == 0 {
		return base.NewErrPicker(balancer.ErrNoValidConn)
	}

	return &roundRobinPicker{
		scs:     scs,
		counter: new(atomic.Uint64),
		hostIDs: hostIDs,
	}
}

// roundRobinPicker implements grpcbalancer.Picker
type roundRobinPicker struct {
	scs     []*pickerHostConn
	counter *atomic.Uint64
	hostIDs hostIDPicker
}

func (p *roundRobinPicker) Pick(info grpcbalancer.PickInfo) (grpcbalancer.PickResult, error) {
	if result, handled, err := p.hostIDs.pickFromContext(info.Ctx); handled {
		return result, err
	}
	if len(p.scs) == 0 {
		return grpcbalancer.PickResult{}, balancer.ErrNoValidConn
	}
	idx := p.counter.Add(1) % uint64(len(p.scs))
	return p.scs[idx].conn.pickResult()
}

var (
	_ balancer.PickerBuilderInit = (*roundRobinPickerBuilderInit)(nil)
	_ balancer.PickerBuilder     = (*roundRobinPickerBuilder)(nil)
	_ grpcbalancer.Picker        = (*roundRobinPicker)(nil)
)
