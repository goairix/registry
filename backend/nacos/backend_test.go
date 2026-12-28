package nacos_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goairix/registry"
	"github.com/goairix/registry/backend/nacos"
	"github.com/nacos-group/nacos-sdk-go/v2/clients/naming_client"
	"github.com/nacos-group/nacos-sdk-go/v2/model"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"
)

type fakeNacosClient struct {
	naming_client.INamingClient
	mu       sync.Mutex
	services map[string][]model.Instance
	subs     map[string][]*vo.SubscribeParam
	failList atomic.Bool
	closed   atomic.Bool
}

func newFakeNacosClient() *fakeNacosClient {
	return &fakeNacosClient{
		services: make(map[string][]model.Instance),
		subs:     make(map[string][]*vo.SubscribeParam),
	}
}

func (f *fakeNacosClient) RegisterInstance(p vo.RegisterInstanceParam) (bool, error) {
	f.mu.Lock()
	inst := model.Instance{
		InstanceId:  fmt.Sprintf("%s#%d#%s#%s", p.Ip, p.Port, p.ClusterName, p.ServiceName),
		Ip:          p.Ip,
		Port:        p.Port,
		Weight:      p.Weight,
		Enable:      p.Enable,
		Healthy:     p.Healthy,
		Ephemeral:   p.Ephemeral,
		ServiceName: p.ServiceName,
		Metadata:    maps.Clone(p.Metadata),
	}
	list := f.services[p.ServiceName]
	updated := false
	for i := range list {
		if list[i].Ip == p.Ip && list[i].Port == p.Port {
			list[i] = inst
			updated = true
			break
		}
	}
	if !updated {
		list = append(list, inst)
	}
	f.services[p.ServiceName] = list
	cbs := append([]*vo.SubscribeParam(nil), f.subs[p.ServiceName]...)
	cp := append([]model.Instance(nil), list...)
	f.mu.Unlock()
	for _, cb := range cbs {
		cb.SubscribeCallback(cp, nil)
	}
	return true, nil
}

func (f *fakeNacosClient) UpdateInstance(p vo.UpdateInstanceParam) (bool, error) {
	return f.RegisterInstance(vo.RegisterInstanceParam{
		Ip:          p.Ip,
		Port:        p.Port,
		Weight:      p.Weight,
		Enable:      p.Enable,
		Healthy:     true,
		Ephemeral:   p.Ephemeral,
		Metadata:    p.Metadata,
		ServiceName: p.ServiceName,
		GroupName:   p.GroupName,
		ClusterName: p.ClusterName,
	})
}

func (f *fakeNacosClient) DeregisterInstance(p vo.DeregisterInstanceParam) (bool, error) {
	f.mu.Lock()
	list := f.services[p.ServiceName]
	next := list[:0]
	for _, item := range list {
		if item.Ip == p.Ip && item.Port == p.Port {
			continue
		}
		next = append(next, item)
	}
	if len(next) == 0 {
		delete(f.services, p.ServiceName)
	} else {
		f.services[p.ServiceName] = next
	}
	cbs := append([]*vo.SubscribeParam(nil), f.subs[p.ServiceName]...)
	cp := append([]model.Instance(nil), next...)
	f.mu.Unlock()
	for _, cb := range cbs {
		cb.SubscribeCallback(cp, nil)
	}
	return true, nil
}

func (f *fakeNacosClient) SelectAllInstances(p vo.SelectAllInstancesParam) ([]model.Instance, error) {
	if f.failList.Load() {
		return nil, errors.New("nacos unavailable")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]model.Instance(nil), f.services[p.ServiceName]...), nil
}

func (f *fakeNacosClient) GetAllServicesInfo(vo.GetAllServiceInfoParam) (model.ServiceList, error) {
	if f.failList.Load() {
		return model.ServiceList{}, errors.New("nacos unavailable")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	doms := make([]string, 0, len(f.services))
	for name := range f.services {
		doms = append(doms, name)
	}
	return model.ServiceList{Count: int64(len(doms)), Doms: doms}, nil
}

func (f *fakeNacosClient) Subscribe(p *vo.SubscribeParam) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.subs[p.ServiceName] = append(f.subs[p.ServiceName], p)
	return nil
}

func (f *fakeNacosClient) Unsubscribe(p *vo.SubscribeParam) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	list := f.subs[p.ServiceName]
	next := list[:0]
	for _, item := range list {
		if item != p {
			next = append(next, item)
		}
	}
	if len(next) == 0 {
		delete(f.subs, p.ServiceName)
	} else {
		f.subs[p.ServiceName] = next
	}
	return nil
}

func (f *fakeNacosClient) CloseClient() {
	f.closed.Store(true)
}

func TestRegisterUpdateHealthCheckAndSubscribe(t *testing.T) {
	fc := newFakeNacosClient()
	b, err := nacos.NewWithClient(fc, nacos.Config{
		Timeout:         2 * time.Second,
		RefreshInterval: 30 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	if err := b.Ping(t.Context()); err != nil {
		t.Fatalf("ping failed: %v", err)
	}

	var unhealthy atomic.Bool
	inst := registry.Instance{
		Scope:   registry.Scope{Protocol: registry.HTTP, Name: "orders"},
		ID:      "orders-1",
		Address: "10.0.0.1:8080",
		Weight:  4,
		Version: "v1.0.0",
		Status:  registry.StatusUp,
	}
	reg, err := b.Register(t.Context(), inst, registry.WithHealthCheck(func(context.Context) error {
		if unhealthy.Load() {
			return errors.New("probe failed")
		}
		return nil
	}, 20*time.Millisecond))
	if err != nil {
		t.Fatalf("register: %v", err)
	}

	sub, err := b.Subscribe(t.Context(), registry.Scope{Protocol: registry.HTTP, Name: "orders"})
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer sub.Close()

	if init := sub.Initial(); len(init.Instances) != 1 || init.Instances[0].Weight != 4 || init.Instances[0].Status != registry.StatusUp {
		t.Fatalf("unexpected initial snapshot: %+v", init)
	}

	// Drain instance via Update.
	inst.Status = registry.StatusDraining
	if err := reg.Update(t.Context(), inst); err != nil {
		t.Fatalf("update draining: %v", err)
	}
	waitForSnapshot(t, sub, func(s registry.Snapshot) bool {
		return len(s.Instances) == 1 && s.Instances[0].Status == registry.StatusDraining
	})

	// Recover to up, then fail health check.
	inst.Status = registry.StatusUp
	if err := reg.Update(t.Context(), inst); err != nil {
		t.Fatalf("update up: %v", err)
	}
	waitForSnapshot(t, sub, func(s registry.Snapshot) bool {
		return len(s.Instances) == 1 && s.Instances[0].Status == registry.StatusUp
	})

	unhealthy.Store(true)
	waitForSnapshot(t, sub, func(s registry.Snapshot) bool {
		return len(s.Instances) == 1 && s.Instances[0].Status == registry.StatusDown
	})

	unhealthy.Store(false)
	waitForSnapshot(t, sub, func(s registry.Snapshot) bool {
		return len(s.Instances) == 1 && s.Instances[0].Status == registry.StatusUp
	})

	if err := reg.Revoke(t.Context()); err != nil {
		t.Fatalf("revoke: %v", err)
	}
	waitForSnapshot(t, sub, func(s registry.Snapshot) bool {
		return s.Err == nil && len(s.Instances) == 0
	})
}

func TestGroupWideSubscribeOutageAndExternalClientOwnership(t *testing.T) {
	fc := newFakeNacosClient()
	b, err := nacos.NewWithClient(fc, nacos.Config{
		Timeout:         2 * time.Second,
		RefreshInterval: 30 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	_, err = b.Register(t.Context(), registry.Instance{
		Scope:   registry.Scope{Protocol: registry.HTTP, Name: "svc-a"},
		ID:      "a-1",
		Address: "10.0.0.1:8080",
	})
	if err != nil {
		t.Fatal(err)
	}

	sub, err := b.Subscribe(t.Context(), registry.Scope{Protocol: registry.HTTP})
	if err != nil {
		t.Fatal(err)
	}
	if len(sub.Initial().Instances) != 1 {
		t.Fatalf("expected 1 instance, got %+v", sub.Initial())
	}

	// Add a second service; refreshLoop picks it up.
	_, err = b.Register(t.Context(), registry.Instance{
		Scope:   registry.Scope{Protocol: registry.HTTP, Name: "svc-b"},
		ID:      "b-1",
		Address: "10.0.0.2:8081",
	})
	if err != nil {
		t.Fatal(err)
	}
	waitForSnapshot(t, sub, func(s registry.Snapshot) bool {
		return s.Err == nil && len(s.Instances) == 2
	})

	// Simulate outage: cached instances preserved with Err != nil.
	fc.failList.Store(true)
	waitForSnapshot(t, sub, func(s registry.Snapshot) bool {
		return s.Err != nil && len(s.Instances) == 2
	})
	fc.failList.Store(false)

	sub.Close()
	if err := b.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	// External client passed via NewWithClient must NOT be closed.
	if fc.closed.Load() {
		t.Fatal("NewWithClient must not close caller-owned client")
	}
	if _, err := b.Subscribe(t.Context(), registry.Scope{Protocol: registry.HTTP}); !errors.Is(err, registry.ErrClosed) {
		t.Fatalf("expected ErrClosed, got %v", err)
	}
}

func TestRPCMetadataFallback(t *testing.T) {
	fc := newFakeNacosClient()
	fc.services["billing"] = []model.Instance{
		{
			InstanceId:  "rpc-1",
			Ip:          "10.0.9.1",
			Port:        50051,
			Weight:      0,
			Enable:      true,
			Healthy:     true,
			ServiceName: "billing",
			Metadata: map[string]string{
				"rpc_version":       "v1.4.0",
				"rpc_env":           "prod",
				"rpc_weight":        "8",
				"rpc_register_time": "1796083200",
			},
		},
	}

	b, err := nacos.NewWithClient(fc, nacos.Config{Timeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	sub, err := b.Subscribe(t.Context(), registry.Scope{Protocol: registry.GRPC, Name: "billing"})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()

	got := sub.Initial().Instances
	if len(got) != 1 || got[0].Version != "v1.4.0" || got[0].Env != "prod" || got[0].Weight != 8 || got[0].RegisteredAt.Unix() != 1796083200 {
		t.Fatalf("unexpected rpc fallback instance: %+v", got)
	}
}

func waitForSnapshot(t *testing.T, sub registry.Subscription, match func(registry.Snapshot) bool) registry.Snapshot {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	for {
		select {
		case s, ok := <-sub.Updates():
			if !ok {
				t.Fatal("subscription closed unexpectedly")
			}
			if match(s) {
				return s
			}
		case <-timer.C:
			t.Fatal("timed out waiting for matching snapshot")
		}
	}
}
