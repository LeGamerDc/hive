// Package balancer provides gRPC load balancer implementations for stateful
// services, plus the building blocks (NewBalancerBuilder, PickerBuilderInit)
// that standards/picker reuses for stateless strategies.
//
// # Usage
//
// Importing this package registers the stateful consistent-hash balancer under
// StatefulKetamaName. Select it in the service config and put the routing keys
// on the context; the picker reads them from there:
//
//	conn, err := grpc.NewClient(target,
//	    grpc.WithDefaultServiceConfig(
//	        fmt.Sprintf(`{"loadBalancingPolicy":%q}`, balancer.StatefulKetamaName)),
//	)
//
//	ctx = sctx.WithNsAndObjectKey(ctx, "my-ns", "user-123") // routeKey = objectKey
//	resp, err := client.DoSomething(ctx, req)
//
// A request carrying no routeKey fails with ErrNoBalanceKey. Use
// sctx.WithHostID to bypass hashing and target one process directly.
//
// # Building a custom strategy
//
// Implement PickerBuilderInit + PickerBuilder and register it with
// NewBalancerBuilder; the returned builder supplies lazy connection and
// attribute updates. Resolvers hand node metadata over with NewNodeAttributes,
// which pickers read back with GetAttributeHost.
package balancer

import (
	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/provider"
	"google.golang.org/grpc/attributes"
	"google.golang.org/grpc/balancer"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/status"
)

// Balancer names
const (
	StatefulKetamaName = "x_stateful_ketama"
)

// Errors
var (
	ErrRetry                      = core.NewRetryableError("connecting, retry")
	ErrNoBalanceKey               = pickErr("no balance key")
	ErrNoValidConn                = pickErr("pick failed, no valid connection")
	ErrParamsInvalidPickedNothing = pickErr("picked nothing due to invalid params")
)

func pickErr(msg string) error {
	return status.Error(codes.Internal, msg)
}

// Attribute keys
type (
	attrHost struct{}
	keyCb    struct{}
)

// NewAttributeHost creates attributes with host information
func NewAttributeHost(host provider.NodeEntryI) *attributes.Attributes {
	return attributes.New(attrHost{}, host)
}

// NewNodeAttributes creates attributes with node information (alias for NewAttributeHost)
func NewNodeAttributes(node provider.NodeEntryI) *attributes.Attributes {
	return NewAttributeHost(node)
}

// GetAttributeHost extracts host information from attributes
func GetAttributeHost(attr *attributes.Attributes) provider.NodeEntryI {
	if attr == nil {
		return nil
	}
	if v := attr.Value(attrHost{}); v != nil {
		return v.(provider.NodeEntryI)
	}
	return nil
}

// NewCbAttributes creates attributes with a callback function
func NewCbAttributes(f func()) *attributes.Attributes {
	return attributes.New(keyCb{}, f)
}

// NewCallbackAttributes creates attributes with a callback function (alias for NewCbAttributes)
func NewCallbackAttributes(f func()) *attributes.Attributes {
	return NewCbAttributes(f)
}

func takeCb(at *attributes.Attributes) (f func(), ok bool) {
	if at == nil {
		return nil, false
	}
	f, ok = at.Value(keyCb{}).(func())
	return
}

// PickerBuilderInit is the interface for initializing picker builders
// This allows sharing data between Picker instances (e.g., cache)
type PickerBuilderInit interface {
	Init() PickerBuilder
}

// PickerBuilder is the interface for building pickers
type PickerBuilder interface {
	Build(info PickerBuildInfo) balancer.Picker
}

// PickerBuildInfo contains information for building a picker
type PickerBuildInfo struct {
	SCs map[balancer.SubConn]SubConnInfo
}

// SubConnInfo contains information about a sub-connection
type SubConnInfo struct {
	Address resolver.Address
	State   connectivity.State
}

// Config is the balancer configuration
type Config struct {
	HealthCheck bool
}

// connState wraps a sub-connection with its state
type connState struct {
	conn  balancer.SubConn
	state connectivity.State
}

func (h *connState) pickResult() (balancer.PickResult, error) {
	switch h.state {
	case connectivity.Ready:
		return balancer.PickResult{SubConn: h.conn}, nil
	case connectivity.Idle:
		h.conn.Connect()
	default:
	}
	return balancer.PickResult{}, ErrRetry
}

// hostConn wraps a host with its connection
type hostConn struct {
	host provider.NodeEntryI
	conn *connState
}
