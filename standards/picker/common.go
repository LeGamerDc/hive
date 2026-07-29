package picker

import (
	"context"

	"github.com/legamerdc/hive/balancer"
	sctx "github.com/legamerdc/hive/context"
	"github.com/legamerdc/hive/provider"
	grpcbalancer "google.golang.org/grpc/balancer"
	"google.golang.org/grpc/connectivity"
)

// pickerConn wraps a sub-connection with the state captured when the picker was built.
type pickerConn struct {
	conn  grpcbalancer.SubConn
	state connectivity.State
}

func (c *pickerConn) pickResult() (grpcbalancer.PickResult, error) {
	switch c.state {
	case connectivity.Ready:
		return grpcbalancer.PickResult{SubConn: c.conn}, nil
	case connectivity.Idle:
		c.conn.Connect()
	}
	return grpcbalancer.PickResult{}, balancer.ErrRetry
}

type pickerHostConn struct {
	host provider.NodeEntryI
	conn *pickerConn
}

// hostIDPicker indexes non-migrating hosts by their logical host ID. Discovery
// guarantees that an active host ID identifies at most one process, so add uses
// replacement semantics. add prefers NodeIDI.ID and falls back to RegisterKey.
type hostIDPicker map[string]*pickerHostConn

func (p hostIDPicker) add(hc *pickerHostConn) {
	var hostID string
	if ider, ok := hc.host.(provider.NodeIDI); ok {
		hostID = ider.ID()
	} else {
		hostID = hc.host.RegisterKey()
	}
	p[hostID] = hc
}

func (p hostIDPicker) pickFromContext(ctx context.Context) (
	grpcbalancer.PickResult, bool, error,
) {
	hostID := sctx.GetHostID(ctx)
	if hostID == "" {
		return grpcbalancer.PickResult{}, false, nil
	}

	hc, ok := p[hostID]
	if !ok {
		return grpcbalancer.PickResult{}, true, ErrHostIDNotFound
	}
	result, err := hc.conn.pickResult()
	return result, true, err
}
