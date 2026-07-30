package picker

import (
	"math/rand"
	"sync"

	"github.com/legamerdc/hive/balancer"
	grpcbalancer "google.golang.org/grpc/balancer"
	"google.golang.org/grpc/balancer/base"
)

// RandomFirstName is the name of the random first balancer
const RandomFirstName = "x_random_first"

func init() {
	grpcbalancer.Register(balancer.NewBalancerBuilder(RandomFirstName,
		&randomFirstPickerBuilderInit{}, balancer.Config{HealthCheck: true}))
}

// randomFirstPickerBuilderInit implements balancer.PickerBuilderInit
type randomFirstPickerBuilderInit struct{}

func (r *randomFirstPickerBuilderInit) Init() balancer.PickerBuilder {
	return &randomFirstPickerBuilder{
		sticky: &stickyHost{},
	}
}

// stickyHost holds the shared sticky host selection
type stickyHost struct {
	mu      sync.Mutex
	hostKey string // RegisterKey of the sticky host
}

// randomFirstPickerBuilder implements balancer.PickerBuilder
// It maintains a single shared sticky host across all Pickers
type randomFirstPickerBuilder struct {
	sticky *stickyHost
}

func (r *randomFirstPickerBuilder) Build(info balancer.PickerBuildInfo) grpcbalancer.Picker {
	if len(info.SCs) == 0 {
		return base.NewErrPicker(grpcbalancer.ErrNoSubConnAvailable)
	}

	hostMap := make(map[string]*pickerHostConn)
	hostIDs := make(hostIDPicker)
	scs := make([]*pickerHostConn, 0, len(info.SCs))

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
		hostMap[host.RegisterKey()] = hc
		scs = append(scs, hc)
	}

	if len(scs) == 0 {
		return base.NewErrPicker(balancer.ErrNoValidConn)
	}

	return &randomFirstPicker{
		hostMap: hostMap,
		hostIDs: hostIDs,
		scs:     scs,
		sticky:  r.sticky,
	}
}

// randomFirstPicker implements grpcbalancer.Picker
// It randomly selects a host on first pick, then sticks to it until it's no longer Ready
type randomFirstPicker struct {
	hostMap map[string]*pickerHostConn // registerKey -> hostConn
	hostIDs hostIDPicker               // host ID -> hostConn
	scs     []*pickerHostConn          // available connections
	sticky  *stickyHost                // shared sticky host
}

func (p *randomFirstPicker) Pick(info grpcbalancer.PickInfo) (grpcbalancer.PickResult, error) {
	if result, handled, err := p.hostIDs.pickFromContext(info.Ctx); handled {
		return result, err
	}
	if len(p.scs) == 0 {
		return grpcbalancer.PickResult{}, balancer.ErrNoValidConn
	}

	p.sticky.mu.Lock()
	defer p.sticky.mu.Unlock()

	// Check if we have a sticky selection and it's still valid
	if p.sticky.hostKey != "" {
		if hc, exists := p.hostMap[p.sticky.hostKey]; exists {
			return hc.conn.pickResult()
		}
		// Clear sticky if host not found
		p.sticky.hostKey = ""
	}

	// Randomly select a new host
	idx := rand.Intn(len(p.scs)) //nolint:gosec // 负载均衡选点，非加密用途
	hc := p.scs[idx]
	p.sticky.hostKey = hc.host.RegisterKey()

	return hc.conn.pickResult()
}

var (
	_ balancer.PickerBuilderInit = (*randomFirstPickerBuilderInit)(nil)
	_ balancer.PickerBuilder     = (*randomFirstPickerBuilder)(nil)
	_ grpcbalancer.Picker        = (*randomFirstPicker)(nil)
)
