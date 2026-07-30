package picker

import (
	"github.com/legamerdc/hive/balancer"
	sctx "github.com/legamerdc/hive/context"
	"github.com/legamerdc/hive/hashring"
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

type ketamaPickerBuilder struct{}

func (k *ketamaPickerBuilder) Build(info balancer.PickerBuildInfo) grpcbalancer.Picker {
	if len(info.SCs) == 0 {
		return base.NewErrPicker(grpcbalancer.ErrNoSubConnAvailable)
	}

	hashMap := make(map[string]any)
	hostIDs := make(hostIDPicker)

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
	}

	if len(hashMap) == 0 {
		return base.NewErrPicker(balancer.ErrNoValidConn)
	}

	return &ketamaPicker{
		ring:    hashring.NewConsistentHash(hashMap, hashring.DefaultReplicas),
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
