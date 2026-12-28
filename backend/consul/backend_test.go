package consul_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goairix/registry"
	"github.com/goairix/registry/backend/consul"
	consulapi "github.com/hashicorp/consul/api"
)

type fakeConsul struct {
	mu          sync.Mutex
	index       uint64
	services    map[string]*consulapi.AgentServiceRegistration
	checkStatus map[string]string
	failHealth  atomic.Bool
}

func newFakeConsul(t *testing.T) (*fakeConsul, *httptest.Server) {
	t.Helper()
	fc := &fakeConsul{
		index:       1,
		services:    make(map[string]*consulapi.AgentServiceRegistration),
		checkStatus: make(map[string]string),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/agent/service/register", func(w http.ResponseWriter, r *http.Request) {
		var reg consulapi.AgentServiceRegistration
		if err := json.NewDecoder(r.Body).Decode(&reg); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		fc.mu.Lock()
		fc.services[reg.ID] = &reg
		if reg.Check != nil && fc.checkStatus[reg.Check.CheckID] == "" {
			fc.checkStatus[reg.Check.CheckID] = consulapi.HealthCritical
		}
		fc.index++
		fc.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/v1/agent/service/deregister/", func(w http.ResponseWriter, r *http.Request) {
		id := strings.TrimPrefix(r.URL.Path, "/v1/agent/service/deregister/")
		fc.mu.Lock()
		delete(fc.services, id)
		delete(fc.checkStatus, "service:"+id)
		fc.index++
		fc.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/v1/agent/check/update/", func(w http.ResponseWriter, r *http.Request) {
		id := strings.TrimPrefix(r.URL.Path, "/v1/agent/check/update/")
		var body struct {
			Status string `json:"Status"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		fc.mu.Lock()
		fc.checkStatus[id] = body.Status
		fc.index++
		fc.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/v1/catalog/services", func(w http.ResponseWriter, r *http.Request) {
		if fc.failHealth.Load() {
			http.Error(w, "unavailable", http.StatusInternalServerError)
			return
		}
		fc.mu.Lock()
		out := map[string][]string{"consul": {}}
		for _, svc := range fc.services {
			out[svc.Name] = append(out[svc.Name], svc.Tags...)
		}
		idx := fc.index
		fc.mu.Unlock()
		w.Header().Set("X-Consul-Index", formatIndex(idx))
		_ = json.NewEncoder(w).Encode(out)
	})
	mux.HandleFunc("/v1/health/service/", func(w http.ResponseWriter, r *http.Request) {
		if fc.failHealth.Load() {
			http.Error(w, "unavailable", http.StatusInternalServerError)
			return
		}
		svcName := strings.TrimPrefix(r.URL.Path, "/v1/health/service/")
		tag := r.URL.Query().Get("tag")
		fc.mu.Lock()
		var entries []*consulapi.ServiceEntry
		for _, svc := range fc.services {
			if svc.Name != svcName {
				continue
			}
			if tag != "" && !slices.Contains(svc.Tags, tag) {
				continue
			}
			st := fc.checkStatus["service:"+svc.ID]
			if st == "" {
				st = consulapi.HealthPassing
			}
			weights := consulapi.AgentWeights{Passing: 1, Warning: 1}
			if svc.Weights != nil {
				weights = *svc.Weights
			}
			entries = append(entries, &consulapi.ServiceEntry{
				Node: &consulapi.Node{Node: "node-1", Address: "127.0.0.1"},
				Service: &consulapi.AgentService{
					ID:        svc.ID,
					Service:   svc.Name,
					Address:   svc.Address,
					Port:      svc.Port,
					Tags:      svc.Tags,
					Meta:      svc.Meta,
					Weights:   weights,
					Namespace: svc.Namespace,
				},
				Checks: consulapi.HealthChecks{
					{CheckID: "service:" + svc.ID, Status: st},
				},
			})
		}
		idx := fc.index
		fc.mu.Unlock()
		w.Header().Set("X-Consul-Index", formatIndex(idx))
		_ = json.NewEncoder(w).Encode(entries)
	})

	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return fc, srv
}

func formatIndex(v uint64) string {
	return string([]byte{byte('0' + (v % 10))})
}

func newBackendForTest(t *testing.T, srv *httptest.Server, extra func(*consul.Config)) *consul.Backend {
	t.Helper()
	cfg := consul.Config{
		Address:         strings.TrimPrefix(srv.URL, "http://"),
		TTL:             3 * time.Second,
		Timeout:         2 * time.Second,
		WaitTime:        50 * time.Millisecond,
		RefreshInterval: 30 * time.Millisecond,
	}
	if extra != nil {
		extra(&cfg)
	}
	b, err := consul.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return b
}

func TestRegisterUpdateHealthCheckAndSubscribe(t *testing.T) {
	_, srv := newFakeConsul(t)
	b := newBackendForTest(t, srv, func(c *consul.Config) { c.Tag = "http" })

	if err := b.Ping(t.Context()); err != nil {
		t.Fatalf("ping failed: %v", err)
	}

	var unhealthy atomic.Bool
	inst := registry.Instance{
		Scope:    registry.Scope{Protocol: registry.HTTP, Name: "orders"},
		ID:       "orders-1",
		Address:  "10.0.0.1:8080",
		Weight:   3,
		Version:  "v1.2.0",
		Status:   registry.StatusUp,
		Metadata: map[string]string{"zone": "a"},
	}
	reg, err := b.Register(t.Context(), inst, registry.WithHealthCheck(func(context.Context) error {
		if unhealthy.Load() {
			return errors.New("probe failed")
		}
		return nil
	}, 25*time.Millisecond))
	if err != nil {
		t.Fatalf("register: %v", err)
	}

	sub, err := b.Subscribe(t.Context(), registry.Scope{Protocol: registry.HTTP, Name: "orders"})
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer sub.Close()

	init := sub.Initial()
	if len(init.Instances) != 1 || init.Instances[0].Address != "10.0.0.1:8080" || init.Instances[0].Weight != 3 || init.Instances[0].Status != registry.StatusUp {
		t.Fatalf("unexpected initial snapshot: %+v", init)
	}

	// Update status to draining and verify subscriber observes StatusDraining.
	inst.Status = registry.StatusDraining
	if err := reg.Update(t.Context(), inst); err != nil {
		t.Fatalf("update draining: %v", err)
	}
	waitForSnapshot(t, sub, func(s registry.Snapshot) bool {
		return len(s.Instances) == 1 && s.Instances[0].Status == registry.StatusDraining
	})

	// Recover to up, then fail health check to verify StatusDown.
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

func TestNamespaceSubscribeAndOutageRetention(t *testing.T) {
	fc, srv := newFakeConsul(t)
	b := newBackendForTest(t, srv, nil)

	_, err := b.Register(t.Context(), registry.Instance{
		Scope:   registry.Scope{Protocol: registry.HTTP, Name: "alpha"},
		ID:      "a-1",
		Address: "10.0.0.1:8080",
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = b.Register(t.Context(), registry.Instance{
		Scope:   registry.Scope{Protocol: registry.HTTP, Name: "beta"},
		ID:      "b-1",
		Address: "10.0.0.2:8081",
	})
	if err != nil {
		t.Fatal(err)
	}

	sub, err := b.Subscribe(t.Context(), registry.Scope{Protocol: registry.HTTP})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()

	if len(sub.Initial().Instances) != 2 {
		t.Fatalf("expected 2 instances across namespace, got %+v", sub.Initial())
	}

	// Simulate Consul outage; snapshot must report Err while keeping cached instances.
	fc.failHealth.Store(true)
	waitForSnapshot(t, sub, func(s registry.Snapshot) bool {
		return s.Err != nil && len(s.Instances) == 2
	})

	// Recover from outage.
	fc.failHealth.Store(false)
	waitForSnapshot(t, sub, func(s registry.Snapshot) bool {
		return s.Err == nil && len(s.Instances) == 2
	})
}

func TestClosedBackendReturnsErrClosed(t *testing.T) {
	_, srv := newFakeConsul(t)
	b := newBackendForTest(t, srv, nil)
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Register(t.Context(), registry.Instance{
		Scope:   registry.Scope{Protocol: registry.HTTP, Name: "orders"},
		ID:      "1",
		Address: "127.0.0.1:8080",
	}); !errors.Is(err, registry.ErrClosed) {
		t.Fatalf("expected ErrClosed, got %v", err)
	}
	if _, err := b.Subscribe(t.Context(), registry.Scope{Protocol: registry.HTTP}); !errors.Is(err, registry.ErrClosed) {
		t.Fatalf("expected ErrClosed, got %v", err)
	}
}

func TestRPCMetadataFallback(t *testing.T) {
	fc, srv := newFakeConsul(t)
	fc.mu.Lock()
	fc.services["rpc-1"] = &consulapi.AgentServiceRegistration{
		ID:      "rpc-1",
		Name:    "billing",
		Address: "10.0.8.1",
		Port:    50051,
		Meta: map[string]string{
			"rpc_version":       "v1.4.0",
			"rpc_env":           "staging",
			"rpc_weight":        "6",
			"rpc_register_time": "1796083200",
		},
	}
	fc.checkStatus["service:rpc-1"] = consulapi.HealthPassing
	fc.mu.Unlock()

	b := newBackendForTest(t, srv, nil)
	sub, err := b.Subscribe(t.Context(), registry.Scope{Protocol: registry.GRPC, Name: "billing"})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()

	got := sub.Initial().Instances
	if len(got) != 1 || got[0].Version != "v1.4.0" || got[0].Env != "staging" || got[0].Weight != 6 || got[0].RegisteredAt.Unix() != 1796083200 {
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
