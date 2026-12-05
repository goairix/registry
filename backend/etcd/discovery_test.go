package etcd

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goairix/registry"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

type getStub struct {
	clientv3.KV
	get func(context.Context, string, ...clientv3.OpOption) (*clientv3.GetResponse, error)
}

func (s getStub) Get(ctx context.Context, k string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	return s.get(ctx, k, opts...)
}

func TestPingUsesDiscoveryRange(t *testing.T) {
	b, err := New(clientv3.Config{Endpoints: []string{"127.0.0.1:1"}}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	want := "/services/"
	b.client.KV = getStub{KV: b.client.KV, get: func(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
		if _, ok := ctx.Deadline(); !ok {
			t.Fatal("missing health check deadline")
		}
		op := clientv3.OpGet(key, opts...)
		if key != want || string(op.RangeBytes()) != clientv3.GetPrefixRangeEnd(want) || op.Limit() != 1 || !op.IsKeysOnly() {
			t.Fatalf("unexpected health check range for %q", key)
		}
		return &clientv3.GetResponse{}, nil
	}}
	if err := b.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
	want = "tenant//http/"
	if err := b.PingScope(t.Context(), registry.Scope{Protocol: registry.HTTP, Namespace: "tenant//http"}); err != nil {
		t.Fatal(err)
	}
}

type watchStub struct {
	clientv3.Watcher
	watch func(context.Context, string, ...clientv3.OpOption) clientv3.WatchChan
}

func (s watchStub) Watch(ctx context.Context, k string, opts ...clientv3.OpOption) clientv3.WatchChan {
	return s.watch(ctx, k, opts...)
}

func nextSnapshot(t *testing.T, s registry.Subscription, f func(registry.Snapshot) bool) registry.Snapshot {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	for {
		select {
		case v, open := <-s.Updates():
			if !open {
				t.Fatal("subscription closed")
			}
			if f(v) {
				return v
			}
		case <-timer.C:
			t.Fatal("timed out waiting for snapshot")
		}
	}
}

func TestWatchRecovery(t *testing.T) {
	b, err := New(clientv3.Config{Endpoints: []string{"localhost:1"}, DialTimeout: time.Second}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	key := "/services/orders/a"
	val := []byte(`{"host":"a","port":80}`)
	var reads atomic.Int32
	b.client.KV = getStub{KV: b.client.KV, get: func(ctx context.Context, k string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
		switch reads.Add(1) {
		case 1:
			return &clientv3.GetResponse{Header: &etcdserverpb.ResponseHeader{Revision: 2}, Kvs: []*mvccpb.KeyValue{{Key: []byte(key), Value: val}}}, nil
		case 2:
			return nil, errors.New("offline")
		default:
			return &clientv3.GetResponse{Header: &etcdserverpb.ResponseHeader{Revision: 15}}, nil
		}
	}}
	streams := make(chan chan clientv3.WatchResponse, 4)
	var watches atomic.Int32
	b.client.Watcher = watchStub{Watcher: b.client.Watcher, watch: func(ctx context.Context, k string, opts ...clientv3.OpOption) clientv3.WatchChan {
		op := clientv3.OpGet(k, opts...)
		if watches.Add(1) == 1 && op.Rev() != 3 {
			t.Errorf("first watch starts at revision %d", op.Rev())
		}
		ch := make(chan clientv3.WatchResponse, 3)
		streams <- ch
		return ch
	}}
	s, err := b.Subscribe(t.Context(), registry.Scope{Protocol: registry.HTTP, Name: "orders"})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if len(s.Initial().Instances) != 1 {
		t.Fatal("missing initial value")
	}
	stream := <-streams
	stream <- clientv3.WatchResponse{Events: []*clientv3.Event{{Kv: &mvccpb.KeyValue{Key: []byte(key), ModRevision: 3, Value: []byte(`{"host":"b","port":90}`)}}}}
	nextSnapshot(t, s, func(v registry.Snapshot) bool { return len(v.Instances) == 1 && v.Instances[0].Address == "b:90" })
	stream <- clientv3.WatchResponse{Canceled: true, CompactRevision: 10}
	nextSnapshot(t, s, func(v registry.Snapshot) bool {
		return v.Err != nil && len(v.Instances) == 1 && v.Instances[0].Address == "b:90"
	})
	nextSnapshot(t, s, func(v registry.Snapshot) bool { return v.Err == nil && len(v.Instances) == 0 })
}

func TestSubscriptionScopesAndLastRelease(t *testing.T) {
	b, c, i, key := fixture(t, registry.HTTP)
	put := func(k, v string) {
		t.Helper()
		if _, err := c.Put(t.Context(), k, v); err != nil {
			t.Fatal(err)
		}
	}
	good := `{"host":"good","port":80}`
	put(key, good)
	put(key+"/nested", good)
	put(i.Namespace+"/other/one", good)
	put(i.Namespace+"/bad/one", `{"address":"foreign:9090"}`)
	acquire := func(scope registry.Scope) registry.Subscription {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		s, err := b.Subscribe(ctx, scope)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	all := acquire(registry.Scope{Protocol: registry.HTTP, Namespace: i.Namespace})
	defer all.Close()
	if len(all.Initial().Instances) != 2 {
		t.Fatal(all.Initial())
	}
	a := acquire(i.Scope)
	other := acquire(i.Scope)
	defer other.Close()
	b.mu.Lock()
	groups := len(b.groups)
	b.mu.Unlock()
	if groups != 2 {
		t.Fatal("identical scopes did not share a watch")
	}
	a.Close()
	a.Close()
	put(key, `{"host":"good","port":65536}`)
	nextSnapshot(t, other, func(v registry.Snapshot) bool { return v.Err == nil && len(v.Instances) == 0 })
	nextSnapshot(t, all, func(v registry.Snapshot) bool {
		return v.Err == nil && len(v.Instances) == 1 && v.Instances[0].Name == "other"
	})
	other.Close()
	all.Close()
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.groups) != 0 {
		t.Fatal("last close retained watches")
	}
}

func TestInitialReadFailure(t *testing.T) {
	b, err := New(clientv3.Config{Endpoints: []string{"127.0.0.1:1"}, DialTimeout: 50 * time.Millisecond}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if _, err := b.Subscribe(t.Context(), registry.Scope{Protocol: registry.GRPC}); err == nil {
		t.Fatal("missing first read error")
	}
}

func TestWatchHandshakeFailureMarksExistingSnapshotStale(t *testing.T) {
	b, err := New(clientv3.Config{Endpoints: []string{"127.0.0.1:1"}, DialTimeout: 50 * time.Millisecond}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	b.client.KV = getStub{KV: b.client.KV, get: func(context.Context, string, ...clientv3.OpOption) (*clientv3.GetResponse, error) {
		return &clientv3.GetResponse{Header: &etcdserverpb.ResponseHeader{Revision: 7}, Kvs: []*mvccpb.KeyValue{{Key: []byte("/services/s/i"), Value: []byte(`{"host":"s","port":80}`)}}}, nil
	}}
	b.client.Watcher = watchStub{Watcher: b.client.Watcher, watch: func(ctx context.Context, _ string, _ ...clientv3.OpOption) clientv3.WatchChan {
		// A connection can fail after Get and before etcd returns a WatchChan.
		<-ctx.Done()
		ch := make(chan clientv3.WatchResponse)
		close(ch)
		return ch
	}}
	s, err := b.Subscribe(t.Context(), registry.Scope{Protocol: registry.HTTP})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	nextSnapshot(t, s, func(s registry.Snapshot) bool {
		return s.Err != nil && len(s.Instances) == 1 && s.Instances[0].Address == "s:80"
	})
}
