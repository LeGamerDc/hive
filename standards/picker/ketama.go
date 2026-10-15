package picker

import (
	"github.com/legamerdc/hive/balancer"
	sctx "github.com/legamerdc/hive/context"
	"github.com/legamerdc/hive/hashring"
	"github.com/legamerdc/hive/provider"
	grpcbalancer "google.golang.org/grpc/balancer"
	"google.golang.org/grpc/balancer/base"
)

// KetamaName is the name of the stateless consistent-hash balancer.
const KetamaName = "x_ketama"

func init() {
	grpcbalancer.Register(balancer.NewBalancerBuilder(KetamaName,
		&ketamaPickerBuilderInit{}, balancer.Config{HealthCheck: true}))
}

type ketamaPickerBuilderInit struct{}

func (k *ketamaPickerBuilderInit) Init() balancer.PickerBuilder {
	return &ketamaPickerBuilder{}
}

type ketamaPickerBuilder struct{ lastRing *hashring.ConsistentHash }

func (k *ketamaPickerBuilder) Build(info balancer.PickerBuildInfo) grpcbalancer.Picker {
	if len(info.SCs) == 0 {
		k.lastRing = nil
		return base.NewErrPicker(grpcbalancer.ErrNoSubConnAvailable)
	}

	hashMap := make(map[string]any, len(info.SCs))
	weights := make(map[string]uint32, len(info.SCs))
	hostIDs := make(hostIDPicker, len(info.SCs))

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
		hashMap[host.RegisterKey()] = hc
		weights[host.RegisterKey()] = provider.NodeWeight(host)
	}

	if len(hashMap) == 0 {
		k.lastRing = nil
		return base.NewErrPicker(balancer.ErrNoValidConn)
	}

	ring, reused := k.lastRing.Rebind(hashMap, weights)
	if !reused {
		ring = hashring.NewWeightedConsistentHash(hashMap, weights, hashring.DefaultReplicas)
	}
	k.lastRing = ring
	return &ketamaPicker{
		ring:    ring,
		hostIDs: hostIDs,
	}
}

// ketamaPicker provides best-effort process affinity for stateless services.
// It intentionally has no object-to-host cache: node-set changes may remap the
// small subset of keys expected from consistent hashing.
type ketamaPicker struct {
	ring    *hashring.ConsistentHash
	hostIDs hostIDPicker
}

func (p *ketamaPicker) Pick(info grpcbalancer.PickInfo) (grpcbalancer.PickResult, error) {
	if result, handled, err := p.hostIDs.pickFromContext(info.Ctx); handled {
		return result, err
	}
	var routeKey string
	if info.Ctx != nil {
		routeKey = sctx.GetRouteKey(info.Ctx)
	}
	if routeKey == "" {
		return grpcbalancer.PickResult{}, balancer.ErrNoBalanceKey
	}

	hc, ok := p.ring.PickByKey(routeKey).(*pickerHostConn)
	if !ok {
		return grpcbalancer.PickResult{}, balancer.ErrNoValidConn
	}
	return hc.conn.pickResult()
}

var (
	_ balancer.PickerBuilderInit = (*ketamaPickerBuilderInit)(nil)
	_ balancer.PickerBuilder     = (*ketamaPickerBuilder)(nil)
	_ grpcbalancer.Picker        = (*ketamaPicker)(nil)
)
