package integration

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/legamerdc/hive/standards/hostmgr"
	"github.com/legamerdc/hive/stream"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
)

func hostmgrConfig(serverCount int) *TestConfig {
	cfg := DefaultTestConfig()
	cfg.ServerCount = serverCount
	cfg.EnableHostStream = true
	return cfg
}

// hostRecvTracker tracks echo messages received per host
type hostRecvTracker struct {
	counts sync.Map // hostID -> *atomic.Int64
}

func (t *hostRecvTracker) inc(hostID string) {
	v, _ := t.counts.LoadOrStore(hostID, &atomic.Int64{})
	v.(*atomic.Int64).Add(1)
}

func (t *hostRecvTracker) get(hostID string) int64 {
	v, ok := t.counts.Load(hostID)
	if !ok {
		return 0
	}
	return v.(*atomic.Int64).Load()
}

func (t *hostRecvTracker) reset(hostID string) {
	t.counts.Store(hostID, &atomic.Int64{})
}

type hostRecvHandler struct {
	hostID  string
	tracker *hostRecvTracker
}

func (h *hostRecvHandler) OnRecv(_ context.Context, _ int32, _ []byte) {
	h.tracker.inc(h.hostID)
}

func (h *hostRecvHandler) OnDisconnect() {}

// waitHostRecv waits until all hosts have received at least expected echo replies.
func waitHostRecv(t *testing.T, tracker *hostRecvTracker, hostIDs []string, expected int64, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		allDone := true
		for _, id := range hostIDs {
			if tracker.get(id) < expected {
				allDone = false
				break
			}
		}
		if allDone {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	for _, id := range hostIDs {
		t.Logf("host %s: recv=%d (expected>=%d)", id, tracker.get(id), expected)
	}
	t.Fatalf("timed out waiting for host echo replies")
}

func newHostMgr(env *TestEnv, tracker *hostRecvTracker) *hostmgr.Manager {
	streamClient := stream.NewClient(env.ClientConn())
	return hostmgr.NewManager(streamClient,
		hostmgr.WithOnConnect(func(hostID string, _ metadata.MD, _ func(context.Context, int32, []byte) error) (hostmgr.ClientHandler, error) {
			return &hostRecvHandler{hostID: hostID, tracker: tracker}, nil
		}),
		hostmgr.WithReconnectBackoff(50*time.Millisecond, 300*time.Millisecond),
	)
}

// TestHostMgrBasicSend starts 3 hosts, sends echo messages to each, and verifies all replies.
func TestHostMgrBasicSend(t *testing.T) {
	env := NewTestEnv(t, hostmgrConfig(3))
	env.Setup()
	defer env.Cleanup()

	hostIDs := make([]string, len(env.servers))
	for i, s := range env.servers {
		hostIDs[i] = s.node.RegisterKey()
	}

	tracker := &hostRecvTracker{}
	mgr := newHostMgr(env, tracker)
	defer mgr.Stop()

	const msgPerHost int64 = 10
	for _, hostID := range hostIDs {
		for range msgPerHost {
			err := mgr.Send(context.Background(), hostID, StreamAPIEcho, []byte("ping"))
			require.NoError(t, err)
		}
	}

	waitHostRecv(t, tracker, hostIDs, msgPerHost, 10*time.Second)

	for _, hostID := range hostIDs {
		t.Logf("host %s: recv=%d", hostID, tracker.get(hostID))
		require.GreaterOrEqual(t, tracker.get(hostID), msgPerHost)
	}
}

// TestHostMgrHostRestart stops one host and starts a replacement,
// then verifies messages can be sent to remaining and new hosts.
func TestHostMgrHostRestart(t *testing.T) {
	env := NewTestEnv(t, hostmgrConfig(3))
	env.Setup()
	defer env.Cleanup()

	tracker := &hostRecvTracker{}
	mgr := newHostMgr(env, tracker)
	defer mgr.Stop()

	hostIDs := make([]string, len(env.servers))
	for i, s := range env.servers {
		hostIDs[i] = s.node.RegisterKey()
	}

	// Phase 1: send to all 3 hosts
	const msgCount int64 = 5
	for _, hostID := range hostIDs {
		for range msgCount {
			require.NoError(t, mgr.Send(context.Background(), hostID, StreamAPIEcho, []byte("phase1")))
		}
	}
	waitHostRecv(t, tracker, hostIDs, msgCount, 10*time.Second)
	t.Log("phase 1 done: all hosts received echo replies")

	// Phase 2: stop server[2]
	removedHostID := hostIDs[2]
	t.Logf(">>> removing host %s", removedHostID)
	mgr.Remove(removedHostID)
	env.RemoveServer(2)
	time.Sleep(2 * time.Second)

	// Phase 3: add replacement server
	newServer := env.AddServer()
	newHostID := newServer.node.RegisterKey()
	t.Logf(">>> added new host %s", newHostID)
	time.Sleep(2 * time.Second)

	// Phase 4: send to remaining hosts + new host
	activeHostIDs := []string{hostIDs[0], hostIDs[1], newHostID}
	for _, id := range activeHostIDs {
		tracker.reset(id)
	}

	for _, hostID := range activeHostIDs {
		for range msgCount {
			require.NoError(t, mgr.Send(context.Background(), hostID, StreamAPIEcho, []byte("phase4")))
		}
	}
	waitHostRecv(t, tracker, activeHostIDs, msgCount, 10*time.Second)

	for _, hostID := range activeHostIDs {
		t.Logf("host %s: recv=%d", hostID, tracker.get(hostID))
		require.GreaterOrEqual(t, tracker.get(hostID), msgCount)
	}
	t.Log("phase 4 done: all active hosts received echo replies after restart")
}
