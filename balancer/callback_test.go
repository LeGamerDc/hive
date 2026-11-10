package balancer

import (
	"testing"
	"time"

	"google.golang.org/grpc/balancer"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/resolver"
)

func TestResolverCallbacksCoalesceWithoutBeingLostToSubConnUpdate(t *testing.T) {
	cc := newMockClientConn()
	b := NewBalancerBuilder("callback-coalescing", &mockPickerBuilderInit{}, Config{}).
		Build(cc, balancer.BuildOptions{}).(*xBalancer)
	t.Cleanup(b.Close)

	// Hold the worker so both address updates and the following connection
	// update are pending at once; their ordering does not depend on scheduling.
	started := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	b.doLast.Do(func() {
		close(started)
		select {
		case <-release:
		case <-t.Context().Done():
		}
	})
	wait := func(done <-chan struct{}, description string) {
		t.Helper()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for %s", description)
		}
	}
	wait(started, "worker gate")

	callbacks := make(chan string, 2)
	node := &mockNodeEntry{registerKey: "node", grpcAddr: "localhost:8080"}
	for _, label := range []string{"old", "latest"} {
		err := b.UpdateClientConnState(balancer.ClientConnState{
			ResolverState: resolver.State{
				Addresses: []resolver.Address{{
					Addr:               node.grpcAddr,
					BalancerAttributes: NewNodeAttributes(node),
				}},
				Attributes: NewCallbackAttributes(func() { callbacks <- label }),
			},
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	cc.mu.Lock()
	sc := cc.subConns[node.grpcAddr]
	cc.mu.Unlock()
	b.UpdateSubConnState(sc, balancer.SubConnState{ConnectivityState: connectivity.Ready})

	// Send rather than close here so the deferred close also releases the gate
	// on any earlier failure, without double-closing the channel.
	release <- struct{}{}
	select {
	case got := <-callbacks:
		if got != "latest" {
			t.Fatalf("callback = %q, want latest; the pending old snapshot should be coalesced", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("latest callback was lost to the subsequent SubConn update")
	}

	// A normal sentinel cannot suppress a remaining VIP callback, so reaching
	// it proves no older or duplicate callback is still waiting to execute.
	drained := make(chan struct{})
	b.doLast.Do(func() { close(drained) })
	wait(drained, "callback drain")
	select {
	case got := <-callbacks:
		t.Fatalf("unexpected additional callback %q", got)
	default:
	}
}
