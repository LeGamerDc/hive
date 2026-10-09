package naming

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

type discoveryTestKV struct {
	clientv3.KV
	get func() (*clientv3.GetResponse, error)
}

func (kv discoveryTestKV) Get(context.Context, string, ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	return kv.get()
}

type discoveryTestWatcher struct {
	clientv3.Watcher
	started chan chan clientv3.WatchResponse
}

func (w discoveryTestWatcher) Watch(ctx context.Context, _ string, _ ...clientv3.OpOption) clientv3.WatchChan {
	events := make(chan clientv3.WatchResponse)
	output := make(chan clientv3.WatchResponse)
	w.started <- events
	go func() {
		defer close(output)
		for {
			select {
			case <-ctx.Done():
				return
			case resp, ok := <-events:
				if !ok {
					return
				}
				select {
				case output <- resp:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return output
}

func nextDiscoveryWatch(t *testing.T, started <-chan chan clientv3.WatchResponse) chan clientv3.WatchResponse {
	t.Helper()
	select {
	case events := <-started:
		return events
	case <-time.After(3 * time.Second):
		t.Fatal("watch did not start")
		return nil
	}
}

func sendDiscoveryEvent(t *testing.T, events chan<- clientv3.WatchResponse, version int) {
	t.Helper()
	resp := clientv3.WatchResponse{Events: []*clientv3.Event{{
		Type: clientv3.EventTypePut,
		Kv:   &mvccpb.KeyValue{Key: []byte(testPrefix + "node"), Value: fmt.Appendf(nil, "%d", version)},
	}}}
	select {
	case events <- resp:
	case <-time.After(3 * time.Second):
		t.Fatal("slow consumer blocked the watch loop")
	}
}

func fillDiscoveryUpdates(t *testing.T, events chan<- clientv3.WatchResponse, updates <-chan []*SimpleEntry) {
	t.Helper()
	for version := 1; version <= cap(updates); version++ {
		sendDiscoveryEvent(t, events, version)
		require.Eventually(t, func() bool { return len(updates) == version }, 3*time.Second, time.Millisecond)
	}
	// Keep producing while the output is full, then stop producing entirely.
	for version := cap(updates) + 1; version <= 32; version++ {
		sendDiscoveryEvent(t, events, version)
	}
	// The fake watcher has one forwarding goroutine. Two empty responses form
	// a barrier: the final PUT has been processed before consumption resumes.
	for range 2 {
		select {
		case events <- clientv3.WatchResponse{}:
		case <-time.After(3 * time.Second):
			t.Fatal("watch loop stopped processing events")
		}
	}
}

func TestDiscovery_Watch_SlowConsumerReceivesLatest(t *testing.T) {
	for _, reconnect := range []bool{false, true} {
		t.Run(fmt.Sprintf("reconnect=%t", reconnect), func(t *testing.T) {
			started := make(chan chan clientv3.WatchResponse, 2)
			getCount := 0
			cli := &clientv3.Client{
				KV: discoveryTestKV{get: func() (*clientv3.GetResponse, error) {
					getCount++
					resp := &clientv3.GetResponse{Header: &etcdserverpb.ResponseHeader{Revision: int64(getCount)}}
					if getCount > 1 {
						resp.Kvs = []*mvccpb.KeyValue{{Key: []byte(testPrefix + "node"), Value: []byte("reconnected")}}
					}
					return resp, nil
				}},
				Watcher: discoveryTestWatcher{started: started},
			}
			d := NewEtcdDiscovery(cli, testPrefix, testUnmarshaller, WithDiscoveryRetry(DiscoveryRetryPolicy{
				Backoff: func(int) time.Duration { return 0 },
			}))
			_, updates, err := d.Watch(t.Context())
			require.NoError(t, err)
			t.Cleanup(d.Stop)
			require.Equal(t, 8, cap(updates))
			events := nextDiscoveryWatch(t, started)
			fillDiscoveryUpdates(t, events, updates)
			want := "32"
			if reconnect {
				close(events)
				_ = nextDiscoveryWatch(t, started)
				want = "reconnected"
			}

			deadline := time.After(3 * time.Second)
			received := 0
			for {
				select {
				case entries, ok := <-updates:
					require.True(t, ok, "watch ended before delivering latest snapshot")
					require.Len(t, entries, 1)
					received++
					if received <= cap(updates) {
						require.Equal(t, fmt.Sprint(received), entries[0].Value, "queued snapshots must remain unchanged")
					}
					if entries[0].Value == want {
						return
					}
				case <-deadline:
					t.Fatalf("latest snapshot %q was lost with no further events", want)
				}
			}
		})
	}
}

func TestDiscovery_WatchLoop_FullChannelStops(t *testing.T) {
	for _, maxRetries := range []bool{false, true} {
		t.Run(fmt.Sprintf("maxRetries=%t", maxRetries), func(t *testing.T) {
			started := make(chan chan clientv3.WatchResponse, 1)
			getErr := errors.New("etcd unavailable")
			cli := &clientv3.Client{
				KV:      discoveryTestKV{get: func() (*clientv3.GetResponse, error) { return nil, getErr }},
				Watcher: discoveryTestWatcher{started: started},
			}
			d := NewEtcdDiscovery(cli, testPrefix, testUnmarshaller, WithDiscoveryRetry(DiscoveryRetryPolicy{
				Backoff:     func(int) time.Duration { return 0 },
				MaxAttempts: 1,
			})).(*EtcdDiscovery[*SimpleEntry])
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			updates := make(chan []*SimpleEntry, 8)
			done := make(chan struct{})
			discoveryActiveWatches.Inc()
			go func() {
				defer close(done)
				d.watchLoop(ctx, make(map[string]*SimpleEntry), 1, updates)
			}()
			events := nextDiscoveryWatch(t, started)
			fillDiscoveryUpdates(t, events, updates)
			if maxRetries {
				close(events)
			} else {
				cancel()
			}

			// Do not drain updates until the producer has exited: shutdown must not
			// depend on a consumer making space, including when ctx is still live.
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				t.Fatal("watch loop did not stop with a full output channel")
			}
			if maxRetries {
				require.NoError(t, ctx.Err())
				require.ErrorIs(t, d.Err(), getErr)
			}
			for range cap(updates) {
				<-updates
			}
			_, ok := <-updates
			require.False(t, ok, "output channel must close after sending stops")
		})
	}
}
