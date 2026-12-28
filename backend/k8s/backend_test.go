package k8s_test

import (
	"errors"
	"testing"
	"time"

	"github.com/goairix/registry"
	"github.com/goairix/registry/backend/k8s"
	discoveryv1 "k8s.io/api/discovery/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func boolPtr(v bool) *bool    { return &v }
func int32Ptr(v int32) *int32 { return &v }
func strPtr(v string) *string { return &v }

func makeSlice(ns, name, svc string, port int32, portName string, ann map[string]string, endpoints ...discoveryv1.Endpoint) *discoveryv1.EndpointSlice {
	return &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:            name,
			Namespace:       ns,
			ResourceVersion: "1",
			Labels:          map[string]string{discoveryv1.LabelServiceName: svc},
			Annotations:     ann,
		},
		AddressType: discoveryv1.AddressTypeIPv4,
		Ports:       []discoveryv1.EndpointPort{{Name: strPtr(portName), Port: int32Ptr(port)}},
		Endpoints:   endpoints,
	}
}

func TestReadOnlyDiscoveryOnlyNoRegistrar(t *testing.T) {
	client := fake.NewSimpleClientset()
	b, err := k8s.NewWithClient(client, k8s.Config{Namespace: "default", Timeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	var iface any = b
	if _, ok := iface.(registry.Registrar); ok {
		t.Fatal("k8s Backend must NOT implement registry.Registrar")
	}
	if _, ok := iface.(registry.Discovery); !ok {
		t.Fatal("k8s Backend must implement registry.Discovery")
	}
	if err := b.Ping(t.Context()); err != nil {
		t.Fatalf("ping failed: %v", err)
	}
}

func TestStatusesDualStackAnnotationsAndLiveUpdates(t *testing.T) {
	slice := makeSlice("prod", "orders-abc", "orders", 8080, "http",
		map[string]string{
			"registry.goairix.io/weight":  "5",
			"gateway.goairix.io/version":  "v2.1.0",
		},
		discoveryv1.Endpoint{
			Addresses:  []string{"10.0.0.1", "fd00::1"},
			Conditions: discoveryv1.EndpointConditions{Ready: boolPtr(true)},
			TargetRef:  &corev1.ObjectReference{Name: "orders-pod-1"},
			Zone:       strPtr("az-1"),
		},
		discoveryv1.Endpoint{
			Addresses:  []string{"10.0.0.2"},
			Conditions: discoveryv1.EndpointConditions{Ready: boolPtr(false), Terminating: boolPtr(true), Serving: boolPtr(true)},
			TargetRef:  &corev1.ObjectReference{Name: "orders-pod-2"},
		},
		discoveryv1.Endpoint{
			Addresses:  []string{"10.0.0.3"},
			Conditions: discoveryv1.EndpointConditions{Ready: boolPtr(false)},
			TargetRef:  &corev1.ObjectReference{Name: "orders-pod-3"},
		},
	)

	client := fake.NewSimpleClientset(slice)
	b, err := k8s.NewWithClient(client, k8s.Config{
		Namespace: "prod",
		PortName:  "http",
		Timeout:   2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	sub, err := b.Subscribe(t.Context(), registry.Scope{Protocol: registry.HTTP, Name: "orders"})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()

	init := sub.Initial()
	if len(init.Instances) != 4 {
		t.Fatalf("expected 4 instances (dual-stack + draining + down), got %d: %+v", len(init.Instances), init.Instances)
	}
	seenIDs := make(map[string]bool)
	var upCount, drainCount, downCount int
	for _, inst := range init.Instances {
		if seenIDs[inst.ID] {
			t.Fatalf("duplicate instance ID: %s", inst.ID)
		}
		seenIDs[inst.ID] = true
		if inst.Weight != 5 || inst.Version != "v2.1.0" {
			t.Fatalf("unexpected weight/version on %+v", inst)
		}
		switch inst.Status {
		case registry.StatusUp:
			upCount++
		case registry.StatusDraining:
			drainCount++
		case registry.StatusDown:
			downCount++
		}
	}
	if upCount != 2 || drainCount != 1 || downCount != 1 {
		t.Fatalf("unexpected status distribution: up=%d drain=%d down=%d", upCount, drainCount, downCount)
	}

	// Delete the slice and confirm subscriber receives empty snapshot.
	if err := client.DiscoveryV1().EndpointSlices("prod").Delete(t.Context(), "orders-abc", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	waitForSnapshot(t, sub, func(s registry.Snapshot) bool {
		return s.Err == nil && len(s.Instances) == 0
	})
}

func TestClusterWideAmbiguousBareNameProtectionAndFQN(t *testing.T) {
	s1 := makeSlice("ns-a", "orders-a", "orders", 8080, "http", nil, discoveryv1.Endpoint{
		Addresses:  []string{"10.1.0.1"},
		Conditions: discoveryv1.EndpointConditions{Ready: boolPtr(true)},
	})
	s2 := makeSlice("ns-b", "orders-b", "orders", 8080, "http", nil, discoveryv1.Endpoint{
		Addresses:  []string{"10.2.0.1"},
		Conditions: discoveryv1.EndpointConditions{Ready: boolPtr(true)},
	})
	s3 := makeSlice("ns-a", "unique-a", "unique", 9090, "http", nil, discoveryv1.Endpoint{
		Addresses:  []string{"10.1.0.9"},
		Conditions: discoveryv1.EndpointConditions{Ready: boolPtr(true)},
	})

	client := fake.NewSimpleClientset(s1, s2, s3)
	b, err := k8s.NewWithClient(client, k8s.Config{Timeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	// Ambiguous bare name across two namespaces must return empty to prevent cross-tenant hijacking.
	bareAmb, err := b.Subscribe(t.Context(), registry.Scope{Protocol: registry.HTTP, Name: "orders"})
	if err != nil {
		t.Fatal(err)
	}
	defer bareAmb.Close()
	if len(bareAmb.Initial().Instances) != 0 {
		t.Fatalf("ambiguous bare name should return empty, got %+v", bareAmb.Initial())
	}

	// Explicit FQN resolves the exact namespace.
	fqn, err := b.Subscribe(t.Context(), registry.Scope{Protocol: registry.HTTP, Name: "orders.ns-b"})
	if err != nil {
		t.Fatal(err)
	}
	defer fqn.Close()
	if got := fqn.Initial().Instances; len(got) != 1 || got[0].Address != "10.2.0.1:8080" || got[0].Namespace != "ns-b" {
		t.Fatalf("unexpected FQN snapshot: %+v", got)
	}

	// Unique bare name resolves cleanly.
	unique, err := b.Subscribe(t.Context(), registry.Scope{Protocol: registry.HTTP, Name: "unique"})
	if err != nil {
		t.Fatal(err)
	}
	defer unique.Close()
	if got := unique.Initial().Instances; len(got) != 1 || got[0].Address != "10.1.0.9:9090" {
		t.Fatalf("unexpected unique bare snapshot: %+v", got)
	}

	// All-services cluster-wide returns all 3 distinct instances without duplication.
	all, err := b.Subscribe(t.Context(), registry.Scope{Protocol: registry.HTTP})
	if err != nil {
		t.Fatal(err)
	}
	defer all.Close()
	if len(all.Initial().Instances) != 3 {
		t.Fatalf("expected 3 total instances, got %d: %+v", len(all.Initial().Instances), all.Initial())
	}

	// Close returns ErrClosed on subsequent Subscribe.
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Subscribe(t.Context(), registry.Scope{Protocol: registry.HTTP}); !errors.Is(err, registry.ErrClosed) {
		t.Fatalf("expected ErrClosed, got %v", err)
	}
}

func TestRPCAnnotationFallback(t *testing.T) {
	slice := makeSlice("prod", "grpc-svc-1", "grpc-svc", 9090, "grpc",
		map[string]string{
			"rpc.goairix.io/weight":  "7",
			"rpc.goairix.io/version": "v3.0.0",
		},
		discoveryv1.Endpoint{
			Addresses:  []string{"10.0.5.1"},
			Conditions: discoveryv1.EndpointConditions{Ready: boolPtr(true)},
		},
	)
	client := fake.NewSimpleClientset(slice)
	b, err := k8s.NewWithClient(client, k8s.Config{Namespace: "prod", PortName: "grpc", Timeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	sub, err := b.Subscribe(t.Context(), registry.Scope{Protocol: registry.GRPC, Name: "grpc-svc"})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	got := sub.Initial().Instances
	if len(got) != 1 || got[0].Weight != 7 || got[0].Version != "v3.0.0" {
		t.Fatalf("expected rpc annotation fallback weight=7 version=v3.0.0, got %+v", got)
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
