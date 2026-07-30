package picker

import (
	"context"
	"errors"
	"fmt"
	"testing"

	statefulbalancer "github.com/legamerdc/hive/balancer"
	sctx "github.com/legamerdc/hive/context"
	"github.com/legamerdc/hive/provider"
	grpcbalancer "google.golang.org/grpc/balancer"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/resolver"
)

type testNode struct {
	key       string
	migrating bool
}

func (n *testNode) RegisterKey() string        { return n.key }
func (n *testNode) RegisterValue() string      { return n.key }
func (n *testNode) GrpcAddr() string           { return n.key }
func (n *testNode) IsMigrating() bool          { return n.migrating }
func (n *testNode) SetMigrating()              { n.migrating = true }
func (n *testNode) CreateTimestamp() int64     { return 0 }
func (n *testNode) Clone() provider.NodeEntryI { clone := *n; return &clone }

type testNodeWithID struct {
	*testNode
	id string
}

func (n *testNodeWithID) ID() string { return n.id }

func (n *testNodeWithID) Clone() provider.NodeEntryI {
	return &testNodeWithID{
		testNode: n.testNode.Clone().(*testNode),
		id:       n.id,
	}
}

type testSubConn struct {
	grpcbalancer.SubConn
	connected bool
}

func (s *testSubConn) Connect() { s.connected = true }

type testPickerEntry struct {
	host  provider.NodeEntryI
	state connectivity.State
}

func pickerBuildInfo(entries ...testPickerEntry) (statefulbalancer.PickerBuildInfo, map[string]*testSubConn) {
	info := statefulbalancer.PickerBuildInfo{
		SCs: make(map[grpcbalancer.SubConn]statefulbalancer.SubConnInfo, len(entries)),
	}
	conns := make(map[string]*testSubConn, len(entries))
	for _, entry := range entries {
		sc := &testSubConn{}
		conns[entry.host.RegisterKey()] = sc
		info.SCs[sc] = statefulbalancer.SubConnInfo{
			Address: resolver.Address{
				Addr:               entry.host.GrpcAddr(),
				BalancerAttributes: statefulbalancer.NewAttributeHost(entry.host),
			},
			State: entry.state,
		}
	}
	return info, conns
}

func readyEntry(host provider.NodeEntryI) testPickerEntry {
	return testPickerEntry{host: host, state: connectivity.Ready}
}

func TestKetamaRegistered(t *testing.T) {
	if grpcbalancer.Get(KetamaName) == nil {
		t.Fatalf("balancer %q is not registered", KetamaName)
	}
}

func TestKetamaPickerAffinityAndDistribution(t *testing.T) {
	info, _ := pickerBuildInfo(
		readyEntry(&testNode{key: "node-1"}),
		readyEntry(&testNode{key: "node-2"}),
		readyEntry(&testNode{key: "node-3"}),
	)
	p := (&ketamaPickerBuilder{}).Build(info)

	first, err := p.Pick(grpcbalancer.PickInfo{
		Ctx: sctx.WithRouteAndObjectKey(context.Background(), "group-1", "object-1"),
	})
	if err != nil {
		t.Fatalf("first Pick() error = %v", err)
	}
	for i := range 20 {
		result, pickErr := p.Pick(grpcbalancer.PickInfo{
			Ctx: sctx.WithRouteAndObjectKey(context.Background(), "group-1", fmt.Sprintf("object-%d", i)),
		})
		if pickErr != nil {
			t.Fatalf("Pick() error = %v", pickErr)
		}
		if result.SubConn != first.SubConn {
			t.Fatal("the same route key must select the same process")
		}
	}

	hits := make(map[grpcbalancer.SubConn]struct{})
	for i := range 1000 {
		result, pickErr := p.Pick(grpcbalancer.PickInfo{
			Ctx: sctx.WithObjectKey(context.Background(), fmt.Sprintf("object-%d", i)),
		})
		if pickErr != nil {
			t.Fatalf("Pick() error = %v", pickErr)
		}
		hits[result.SubConn] = struct{}{}
	}
	if len(hits) != 3 {
		t.Fatalf("ketama used %d processes, want 3", len(hits))
	}
}

func TestKetamaPickerRequiresRouteKey(t *testing.T) {
	info, _ := pickerBuildInfo(
		readyEntry(&testNode{key: "node-1"}),
		readyEntry(&testNode{key: "node-2"}),
		readyEntry(&testNode{key: "node-3"}),
	)
	p := (&ketamaPickerBuilder{}).Build(info)

	_, err := p.Pick(grpcbalancer.PickInfo{Ctx: context.Background()})
	if !errors.Is(err, statefulbalancer.ErrNoBalanceKey) {
		t.Fatalf("Pick() without route key error = %v, want %v", err, statefulbalancer.ErrNoBalanceKey)
	}
}

func TestKetamaPickerOnlyRemapsKeysToAddedNode(t *testing.T) {
	info, _ := pickerBuildInfo(
		readyEntry(&testNode{key: "node-1"}),
		readyEntry(&testNode{key: "node-2"}),
		readyEntry(&testNode{key: "node-3"}),
	)
	before := (&ketamaPickerBuilder{}).Build(info)

	added := &testNode{key: "node-4"}
	addedSC := &testSubConn{}
	info.SCs[addedSC] = statefulbalancer.SubConnInfo{
		Address: resolver.Address{
			Addr:               added.GrpcAddr(),
			BalancerAttributes: statefulbalancer.NewAttributeHost(added),
		},
		State: connectivity.Ready,
	}
	after := (&ketamaPickerBuilder{}).Build(info)

	moved := 0
	unchanged := 0
	for i := range 2000 {
		ctx := sctx.WithObjectKey(context.Background(), fmt.Sprintf("key-%d", i))
		oldResult, oldErr := before.Pick(grpcbalancer.PickInfo{Ctx: ctx})
		newResult, newErr := after.Pick(grpcbalancer.PickInfo{Ctx: ctx})
		if oldErr != nil || newErr != nil {
			t.Fatalf("Pick() errors before=%v after=%v", oldErr, newErr)
		}
		if oldResult.SubConn == newResult.SubConn {
			unchanged++
			continue
		}
		moved++
		if newResult.SubConn != addedSC {
			t.Fatal("adding a node remapped a key between two existing nodes")
		}
	}
	if moved == 0 || unchanged == 0 {
		t.Fatalf("unexpected remapping: moved=%d unchanged=%d", moved, unchanged)
	}
}

func TestStandardPickersHonorHostID(t *testing.T) {
	target := &testNodeWithID{
		testNode: &testNode{key: "node-2"},
		id:       "host-2",
	}
	info, conns := pickerBuildInfo(
		readyEntry(&testNodeWithID{testNode: &testNode{key: "node-1"}, id: "host-1"}),
		readyEntry(target),
	)

	builders := map[string]statefulbalancer.PickerBuilder{
		"round_robin":  &roundRobinPickerBuilder{},
		"random_first": (&randomFirstPickerBuilderInit{}).Init(),
		"ketama":       &ketamaPickerBuilder{},
	}
	for name, builder := range builders {
		t.Run(name, func(t *testing.T) {
			p := builder.Build(info)
			ctx := sctx.WithRouteAndObjectKey(context.Background(), "route", "object")
			ctx = sctx.WithHostID(ctx, target.ID())
			result, err := p.Pick(grpcbalancer.PickInfo{Ctx: ctx})
			if err != nil {
				t.Fatalf("Pick() error = %v", err)
			}
			if result.SubConn != conns[target.RegisterKey()] {
				t.Fatal("host ID did not override the normal picker policy")
			}

			_, err = p.Pick(grpcbalancer.PickInfo{
				Ctx: sctx.WithHostID(context.Background(), "missing-host"),
			})
			if !errors.Is(err, ErrHostIDNotFound) {
				t.Fatalf("unknown host ID error = %v, want %v", err, ErrHostIDNotFound)
			}
		})
	}
}

func TestPickersFallBackToRegisterKeyForHostID(t *testing.T) {
	info, conns := pickerBuildInfo(
		readyEntry(&testNode{key: "node-1"}),
		readyEntry(&testNode{key: "node-2"}),
	)

	builders := map[string]statefulbalancer.PickerBuilder{
		"round_robin":  &roundRobinPickerBuilder{},
		"random_first": (&randomFirstPickerBuilderInit{}).Init(),
		"ketama":       &ketamaPickerBuilder{},
		"specify":      &specifyPickerBuilder{},
	}
	for name, builder := range builders {
		t.Run(name, func(t *testing.T) {
			p := builder.Build(info)
			result, err := p.Pick(grpcbalancer.PickInfo{
				Ctx: sctx.WithHostID(context.Background(), "node-1"),
			})
			if err != nil {
				t.Fatalf("host ID Pick() error = %v", err)
			}
			if result.SubConn != conns["node-1"] {
				t.Fatal("host ID did not fall back to RegisterKey")
			}
		})
	}
}

func TestPickersExcludeMigratingHostsFromHostIDs(t *testing.T) {
	targetWithID := &testNodeWithID{
		testNode: &testNode{key: "node-1", migrating: true},
		id:       "host-1",
	}
	legacyTarget := &testNode{key: "legacy-host", migrating: true}
	active := &testNodeWithID{testNode: &testNode{key: "node-2"}, id: "host-2"}
	info, _ := pickerBuildInfo(readyEntry(targetWithID), readyEntry(legacyTarget), readyEntry(active))

	builders := map[string]statefulbalancer.PickerBuilder{
		"round_robin":  &roundRobinPickerBuilder{},
		"random_first": (&randomFirstPickerBuilderInit{}).Init(),
		"ketama":       &ketamaPickerBuilder{},
		"specify":      &specifyPickerBuilder{},
	}
	for name, builder := range builders {
		t.Run(name, func(t *testing.T) {
			p := builder.Build(info)
			for _, hostID := range []string{targetWithID.ID(), legacyTarget.RegisterKey()} {
				_, err := p.Pick(grpcbalancer.PickInfo{
					Ctx: sctx.WithHostID(context.Background(), hostID),
				})
				if !errors.Is(err, ErrHostIDNotFound) {
					t.Fatalf("migrating host ID %q error = %v, want %v",
						hostID, err, ErrHostIDNotFound)
				}
			}
		})
	}
}

func TestHostIDPicker(t *testing.T) {
	p := make(hostIDPicker)
	legacySC := &testSubConn{}
	p.add(&pickerHostConn{
		host: &testNode{key: "legacy-host"},
		conn: &pickerConn{conn: legacySC, state: connectivity.Ready},
	})
	legacyResult, handled, err := p.pickFromContext(
		sctx.WithHostID(context.Background(), "legacy-host"),
	)
	if err != nil || !handled || legacyResult.SubConn != legacySC {
		t.Fatalf("RegisterKey fallback = (%v, %v, %v), want legacy SubConn without error",
			legacyResult.SubConn, handled, err)
	}

	firstSC := &testSubConn{}
	secondSC := &testSubConn{}
	first := &pickerHostConn{
		host: &testNodeWithID{testNode: &testNode{key: "node-1"}, id: "shared-host"},
		conn: &pickerConn{conn: firstSC, state: connectivity.Ready},
	}
	second := &pickerHostConn{
		host: &testNodeWithID{testNode: &testNode{key: "node-2"}, id: "shared-host"},
		conn: &pickerConn{conn: secondSC, state: connectivity.Ready},
	}
	p.add(first)
	p.add(second)
	if len(p) != 2 {
		t.Fatalf("hostIDPicker length = %d, want 2", len(p))
	}

	result, handled, err := p.pickFromContext(sctx.WithHostID(context.Background(), "shared-host"))
	if err != nil || !handled {
		t.Fatalf("pickFromContext() = (_, %v, %v), want handled without error", handled, err)
	}
	if result.SubConn != secondSC {
		t.Fatal("add() did not replace the previous host with the same ID")
	}

	_, handled, err = p.pickFromContext(context.Background())
	if handled || err != nil {
		t.Fatalf("pickFromContext() without host ID = (_, %v, %v), want (_, false, nil)", handled, err)
	}

	_, handled, err = p.pickFromContext(sctx.WithHostID(context.Background(), "missing"))
	if !handled || !errors.Is(err, ErrHostIDNotFound) {
		t.Fatalf("missing host = (_, %v, %v), want (_, true, %v)", handled, err, ErrHostIDNotFound)
	}
}

func TestHostIDPickerConnectsIdleHost(t *testing.T) {
	target := &testNodeWithID{testNode: &testNode{key: "node-1"}, id: "host-1"}
	info, conns := pickerBuildInfo(testPickerEntry{host: target, state: connectivity.Idle})
	p := (&ketamaPickerBuilder{}).Build(info)

	_, err := p.Pick(grpcbalancer.PickInfo{
		Ctx: sctx.WithHostID(context.Background(), target.ID()),
	})
	if !errors.Is(err, statefulbalancer.ErrRetry) {
		t.Fatalf("Pick() error = %v, want %v", err, statefulbalancer.ErrRetry)
	}
	if !conns[target.RegisterKey()].connected {
		t.Fatal("Idle host was not connected")
	}
}

func TestSpecifyPickerContract(t *testing.T) {
	target := &testNodeWithID{testNode: &testNode{key: "node-1"}, id: "host-1"}
	info, conns := pickerBuildInfo(readyEntry(target))
	p := (&specifyPickerBuilder{}).Build(info)

	result, err := p.Pick(grpcbalancer.PickInfo{
		Ctx: sctx.WithHostID(context.Background(), target.ID()),
	})
	if err != nil {
		t.Fatalf("Pick() error = %v", err)
	}
	if result.SubConn != conns[target.RegisterKey()] {
		t.Fatal("Specify picker selected the wrong host")
	}

	_, err = p.Pick(grpcbalancer.PickInfo{Ctx: context.Background()})
	if !errors.Is(err, ErrNoHostID) {
		t.Fatalf("keyless Pick() error = %v, want %v", err, ErrNoHostID)
	}

	legacy := &testNode{key: "legacy-host"}
	legacyInfo, legacyConns := pickerBuildInfo(readyEntry(legacy))
	legacyResult, err := (&specifyPickerBuilder{}).Build(legacyInfo).Pick(grpcbalancer.PickInfo{
		Ctx: sctx.WithHostID(context.Background(), legacy.RegisterKey()),
	})
	if err != nil {
		t.Fatalf("RegisterKey fallback error = %v", err)
	}
	if legacyResult.SubConn != legacyConns[legacy.RegisterKey()] {
		t.Fatal("Specify picker did not fall back to RegisterKey")
	}
}

var (
	_ provider.NodeEntryI = (*testNode)(nil)
	_ provider.NodeEntryI = (*testNodeWithID)(nil)
	_ provider.NodeIDI    = (*testNodeWithID)(nil)
)
