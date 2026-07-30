package picker

import (
	"github.com/legamerdc/hive/balancer"
	grpcbalancer "google.golang.org/grpc/balancer"
	"google.golang.org/grpc/balancer/base"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// SpecifyName is the name of the specify balancer
const SpecifyName = "x_specify"

// Errors for host ID selection and the specify picker.
var (
	ErrNoHostID       = status.Error(codes.Internal, "no host id in context")
	ErrHostIDNotFound = status.Error(codes.Internal, "host id not found")
)

func init() {
	grpcbalancer.Register(balancer.NewBalancerBuilder(SpecifyName,
		&specifyPickerBuilderInit{}, balancer.Config{HealthCheck: true}))
}

// specifyPickerBuilderInit implements balancer.PickerBuilderInit
type specifyPickerBuilderInit struct{}

func (s *specifyPickerBuilderInit) Init() balancer.PickerBuilder {
	return &specifyPickerBuilder{}
}

// specifyPickerBuilder implements balancer.PickerBuilder
type specifyPickerBuilder struct{}

func (s *specifyPickerBuilder) Build(info balancer.PickerBuildInfo) grpcbalancer.Picker {
	if len(info.SCs) == 0 {
		return base.NewErrPicker(grpcbalancer.ErrNoSubConnAvailable)
	}

	idMap := make(hostIDPicker)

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
		idMap.add(hc)
	}

	if len(idMap) == 0 {
		return base.NewErrPicker(balancer.ErrNoValidConn)
	}

	return &specifyPicker{idMap: idMap}
}

// specifyPicker implements grpcbalancer.Picker
// It selects a host based on the host ID from context
type specifyPicker struct {
	idMap hostIDPicker
}

func (p *specifyPicker) Pick(info grpcbalancer.PickInfo) (grpcbalancer.PickResult, error) {
	if result, handled, err := p.idMap.pickFromContext(info.Ctx); handled {
		return result, err
	}
	return grpcbalancer.PickResult{}, ErrNoHostID
}

var (
	_ balancer.PickerBuilderInit = (*specifyPickerBuilderInit)(nil)
	_ balancer.PickerBuilder     = (*specifyPickerBuilder)(nil)
	_ grpcbalancer.Picker        = (*specifyPicker)(nil)
)
