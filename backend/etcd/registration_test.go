package etcd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goairix/registry"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func fixture(t *testing.T, p registry.Protocol) (*Backend, *clientv3.Client, registry.Instance, string) {
	t.Helper()
	ep := os.Getenv("ETCD_INTEGRATION_ENDPOINT")
	if ep == "" {
		t.Skip("ETCD_INTEGRATION_ENDPOINT is required")
	}
	cfg := clientv3.Config{Endpoints: []string{ep}, DialTimeout: time.Second}
	b, err := New(cfg, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	c, err := clientv3.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	dir := fmt.Sprintf("/registry-tests/%d", time.Now().UnixNano())
	t.Cleanup(func() {
		if err := b.Close(); err != nil {
			t.Error(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, _ = c.Delete(ctx, dir+"/", clientv3.WithPrefix())
		_ = c.Close()
	})
	inst := registry.Instance{Scope: registry.Scope{Namespace: dir, Name: "files", Protocol: p}, ID: "one", Address: "localhost:8080", Status: "up", Weight: 3}
	return b, c, inst, dir + "/files/one"
}

func lookup(t *testing.T, c *clientv3.Client, key string) *mvccpb.KeyValue {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	rsp, err := c.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if len(rsp.Kvs) == 0 {
		return nil
	}
	return rsp.Kvs[0]
}

func eventually(t *testing.T, what string, f func() bool) {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for !f() {
		if time.Now().After(deadline) {
			t.Fatal(what)
		}
		time.Sleep(15 * time.Millisecond)
	}
}

func TestRegistrationLifecycle(t *testing.T) {
	for _, proto := range []registry.Protocol{registry.HTTP, registry.GRPC} {
		t.Run(string(proto), func(t *testing.T) {
			b, c, i, key := fixture(t, proto)
			var down atomic.Bool
			changes := make(chan registry.Instance, 8)
			initial, cancel := context.WithCancel(t.Context())
			handle, err := b.Register(initial, i, registry.WithOnChange(func(i registry.Instance) { changes <- i }), registry.WithHealthCheck(func(context.Context) error {
				if down.Load() {
					return errors.New("down")
				}
				return nil
			}, 25*time.Millisecond))
			cancel()
			if err != nil {
				t.Fatal(err)
			}
			old := lookup(t, c, key)
			if err := handle.Update(t.Context(), i); err != nil {
				t.Fatal(err)
			}
			got := lookup(t, c, key)
			if old.Lease != got.Lease || old.ModRevision != got.ModRevision {
				t.Fatal("duplicate changed key")
			}
			i.Address = "localhost:8090"
			if err := handle.Update(t.Context(), i); err != nil {
				t.Fatal(err)
			}
			got = lookup(t, c, key)
			if got.Lease != old.Lease || got.ModRevision <= old.ModRevision {
				t.Fatal("update replaced lease")
			}
			if _, err := c.Delete(t.Context(), key); err != nil {
				t.Fatal(err)
			}
			eventually(t, "deleted key not repaired on live lease", func() bool { kv := lookup(t, c, key); return kv != nil && kv.Lease == old.Lease })
			got = lookup(t, c, key)
			v, err := decode(i.Scope, key, got.Value)
			if err != nil {
				t.Fatal(err)
			}
			v.Weight, v.Status = 7, "down"
			val, _ := encode(v)
			if _, err := c.Put(t.Context(), key, string(val), clientv3.WithIgnoreLease()); err != nil {
				t.Fatal(err)
			}
			eventually(t, "no ownership callback", func() bool {
				select {
				case v := <-changes:
					return v.Status == "down" && v.Weight == 7 && v.ID == "one"
				default:
					return false
				}
			})
			if _, err := c.Revoke(t.Context(), clientv3.LeaseID(got.Lease)); err != nil {
				t.Fatal(err)
			}
			eventually(t, "lease not recovered with observed state", func() bool {
				kv := lookup(t, c, key)
				if kv == nil || kv.Lease == old.Lease {
					return false
				}
				v, e := decode(i.Scope, key, kv.Value)
				return e == nil && v.Status == "down" && v.Weight == 7
			})
			down.Store(true)
			eventually(t, "failed probe retained key", func() bool { return lookup(t, c, key) == nil })
			i.Address = "localhost:9000"
			if err := handle.Update(t.Context(), i); err != nil {
				t.Fatal(err)
			}
			if lookup(t, c, key) != nil {
				t.Fatal("published while unhealthy")
			}
			down.Store(false)
			eventually(t, "failed to recover latest address", func() bool {
				kv := lookup(t, c, key)
				if kv == nil {
					return false
				}
				v, _ := decode(i.Scope, key, kv.Value)
				return v.Address == i.Address
			})
			if err := handle.Revoke(t.Context()); err != nil {
				t.Fatal(err)
			}
			if lookup(t, c, key) != nil {
				t.Fatal("key remained after revoke")
			}
		})
	}
}

func TestLateRecoveryAfterClose(t *testing.T) {
	b, c, i, key := fixture(t, registry.HTTP)
	old, err := b.Register(t.Context(), i)
	if err != nil {
		t.Fatal(err)
	}
	old.Stop()
	eventually(t, "stopped handle kept lease alive", func() bool { return lookup(t, c, key) == nil })
	next, err := b.Register(t.Context(), i)
	if err != nil {
		t.Fatal(err)
	}
	lease := lookup(t, c, key).Lease
	if err := old.Revoke(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := lookup(t, c, key); got == nil || got.Lease != lease {
		t.Fatal("old owner removed successor")
	}
	if err := old.Update(t.Context(), i); err == nil {
		t.Fatal("stopped handle accepted update")
	}
	if err := next.Revoke(t.Context()); err != nil {
		t.Fatal(err)
	}
}

// dropReplyKV runs the actual transaction, then drops its successful response.
type dropReplyKV struct {
	clientv3.KV
	committed chan struct{}
}
type dropReplyTxn struct {
	clientv3.Txn
	ctx       context.Context
	committed chan struct{}
}

func (k dropReplyKV) Txn(ctx context.Context) clientv3.Txn {
	return &dropReplyTxn{k.KV.Txn(ctx), ctx, k.committed}
}
func (x *dropReplyTxn) If(c ...clientv3.Cmp) clientv3.Txn    { x.Txn = x.Txn.If(c...); return x }
func (x *dropReplyTxn) Then(ops ...clientv3.Op) clientv3.Txn { x.Txn = x.Txn.Then(ops...); return x }
func (x *dropReplyTxn) Else(ops ...clientv3.Op) clientv3.Txn { x.Txn = x.Txn.Else(ops...); return x }
func (x *dropReplyTxn) Commit() (*clientv3.TxnResponse, error) {
	resp, err := x.Txn.Commit()
	if err != nil {
		return resp, err
	}
	close(x.committed)
	<-x.ctx.Done()
	return nil, x.ctx.Err()
}

type failedRevoke struct {
	clientv3.Lease
	err error
}

func (f failedRevoke) Revoke(context.Context, clientv3.LeaseID) (*clientv3.LeaseRevokeResponse, error) {
	return nil, f.err
}

func TestCanceledPublishCleansCommittedLease(t *testing.T) {
	for _, revokeFails := range []bool{false, true} {
		t.Run(fmt.Sprintf("revokeFails=%v", revokeFails), func(t *testing.T) {
			b, c, i, key := fixture(t, registry.HTTP)
			revokeErr := errors.New("revoke unavailable")
			if revokeFails {
				b.client.Lease = failedRevoke{Lease: b.client.Lease, err: revokeErr}
			}
			committed := make(chan struct{})
			b.client.KV = dropReplyKV{b.client.KV, committed}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			result := make(chan error, 1)
			go func() { _, err := b.Register(ctx, i); result <- err }()
			select {
			case <-committed:
			case <-time.After(3 * time.Second):
				t.Fatal("transaction did not commit")
			}
			if lookup(t, c, key) == nil {
				t.Fatal("missing committed key")
			}
			cancel()
			if err := <-result; !errors.Is(err, context.Canceled) || errors.Is(err, revokeErr) != revokeFails {
				t.Fatalf("canceled register: %v", err)
			}
			if revokeFails {
				eventually(t, "unrenewed lease did not expire", func() bool { return lookup(t, c, key) == nil })
			} else if lookup(t, c, key) != nil {
				t.Fatal("retained lease after a lost transaction response")
			}
			b.mu.Lock()
			defer b.mu.Unlock()
			if n := len(b.registrations); n != 0 {
				t.Fatalf("backend retained %d failed registrations", n)
			}
		})
	}
}

func TestStopFromHealthProbe(t *testing.T) {
	b, c, i, key := fixture(t, registry.HTTP)
	stopped := make(chan error, 1)
	_, err := b.Register(t.Context(), i, registry.WithHealthCheck(func(context.Context) error { stopped <- b.Close(); return nil }, time.Millisecond*20))
	if err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("probe could not close its own backend")
	}
	if lookup(t, c, key) != nil {
		t.Fatal("probe shutdown retained its key")
	}
}

func TestOwnershipChangeStopsRecovery(t *testing.T) {
	b, c, i, key := fixture(t, registry.GRPC)
	var changes atomic.Int32
	old, err := b.Register(t.Context(), i, registry.WithOnChange(func(registry.Instance) { changes.Add(1) }))
	if err != nil {
		t.Fatal(err)
	}
	// A legacy writer can replace even an occupied key.
	g, err := c.Grant(t.Context(), 60)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Revoke(context.Background(), g.ID)
	data, _ := encode(i)
	if _, err = c.Put(t.Context(), key, string(data), clientv3.WithLease(g.ID)); err != nil {
		t.Fatal(err)
	}
	eventually(t, "stale owner remained active", func() bool { return old.(*registration).ctx.Err() != nil })
	if err := old.Revoke(t.Context()); err != nil {
		t.Fatal(err)
	}
	if lease := lookup(t, c, key).Lease; lease != int64(g.ID) {
		t.Fatal("revoked successor lease")
	}
	if _, err = c.Delete(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	if err := old.Update(t.Context(), i); err == nil {
		t.Fatal("old owner accepted new writes")
	}
	if changes.Load() != 0 {
		t.Fatal("callback consumed another owner's write")
	}
}

func TestSlowCallbackDoesNotBlockLease(t *testing.T) {
	b, c, i, key := fixture(t, registry.GRPC)
	entered, release := make(chan struct{}), make(chan struct{})
	var last atomic.Int32
	_, err := b.Register(t.Context(), i, registry.WithOnChange(func(got registry.Instance) {
		if last.Swap(int32(got.Weight)) == 0 {
			close(entered)
			<-release
		}
	}))
	if err != nil {
		t.Fatal(err)
	}
	var unblock sync.Once
	defer unblock.Do(func() { close(release) })
	initial := lookup(t, c, key)
	publishWeight := func(weight int) {
		i.Weight = weight
		val, err := encode(i)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.Put(t.Context(), key, string(val), clientv3.WithIgnoreLease()); err != nil {
			t.Fatal(err)
		}
	}
	publishWeight(10)
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("callback not invoked")
	}
	for weight := 11; weight <= 24; weight++ {
		publishWeight(weight)
	}
	// Wait beyond the original TTL while the callback remains blocked.
	time.Sleep(4 * time.Second)
	if kv := lookup(t, c, key); kv == nil || kv.Lease != initial.Lease {
		t.Fatal("slow callback starved renewal")
	}
	unblock.Do(func() { close(release) })
	eventually(t, "latest callback state not delivered", func() bool { return last.Load() == 24 })
}

func TestLegacyNamespaceBytesAcrossRegistrationAndDiscovery(t *testing.T) {
	for _, tc := range []struct {
		protocol              registry.Protocol
		namespace, wirePrefix string
	}{
		{registry.HTTP, "tenant/services", "tenant/services/"},
		{registry.HTTP, "/tenant//services//", "/tenant//services//"},
		{registry.HTTP, "/", "/"},
		{registry.HTTP, "", "/services/"},
		{registry.GRPC, "//tenant//services//", "/tenant//services/"},
		{registry.GRPC, "////", "/grpc/"},
	} {
		t.Run(string(tc.protocol)+"-"+tc.namespace, func(t *testing.T) {
			b, c, i, _ := fixture(t, tc.protocol)
			i.Namespace = tc.namespace
			i.Name = fmt.Sprintf("compat-%d", time.Now().UnixNano())
			i.Address = "[::1]:8080"
			legacyKey := tc.wirePrefix + i.Name + "/old"
			data := `{"host":"[::1]","port":8080}`
			if i.Protocol == registry.GRPC {
				data = `{"address":"[::1]:8080","status":"up"}`
			}
			if _, err := c.Put(t.Context(), legacyKey, data); err != nil {
				t.Fatal(err)
			}
			defer func() {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				_, _ = c.Delete(ctx, legacyKey)
			}()
			sub, err := b.Subscribe(t.Context(), i.Scope)
			if err != nil {
				t.Fatal(err)
			}
			defer sub.Close()
			seen := sub.Initial().Instances
			if len(seen) != 1 || seen[0].Address != i.Address || seen[0].ID != "old" {
				t.Fatalf("legacy record at %q missing: %+v", legacyKey, seen)
			}
			handle, err := b.Register(t.Context(), i)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := handle.Revoke(t.Context()); err != nil {
					t.Error(err)
				}
			}()
			got := lookup(t, c, tc.wirePrefix+i.Name+"/"+i.ID)
			if got == nil {
				t.Fatal("publisher changed legacy key bytes")
			}
			if i.Protocol == registry.HTTP {
				var record httpRecord
				if err := json.Unmarshal(got.Value, &record); err != nil {
					t.Fatal(err)
				}
				if oldAddr := fmt.Sprintf("%s:%d", record.Host, record.Port); oldAddr != i.Address {
					t.Fatalf("old gateway would dial %q", oldAddr)
				}
			}
		})
	}
}
