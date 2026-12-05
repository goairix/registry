package registry_test

import (
	"context"
	"errors"
	"testing"

	"github.com/goairix/registry"
)

func TestSnapshotIsolation(t *testing.T) {
	previous := registry.Snapshot{Instances: []registry.Instance{{ID: "a", Tags: []string{"v1"}, Metadata: map[string]string{"env": "dev"}, Properties: map[string]string{"role": "primary"}}}}
	next := previous.Clone()
	next.Instances[0].ID = "b"
	next.Instances[0].Metadata["env"] = "prod"
	next.Instances[0].Properties["role"] = "replica"
	next.Instances[0].Tags[0] = "v2"
	got := previous.Instances[0]
	if got.ID != "a" || got.Tags[0] != "v1" || got.Metadata["env"] != "dev" || got.Properties["role"] != "primary" {
		t.Fatalf("snapshot mutated: %+v", got)
	}
}

// A pure client can implement Discovery without registration or transport dependencies.
type discoveryOnly func(context.Context, registry.Scope) (registry.Subscription, error)

func (f discoveryOnly) Subscribe(ctx context.Context, scope registry.Scope) (registry.Subscription, error) {
	return f(ctx, scope)
}

func TestDiscoveryOnlyClient(t *testing.T) {
	scope := registry.Scope{Protocol: registry.GRPC, Name: "orders"}
	unavailable := errors.New("unavailable")
	var client registry.Discovery = discoveryOnly(func(_ context.Context, got registry.Scope) (registry.Subscription, error) {
		if got != scope {
			t.Fatalf("wrong scope: %+v", got)
		}
		return nil, unavailable
	})
	if _, err := client.Subscribe(t.Context(), scope); !errors.Is(err, unavailable) {
		t.Fatal(err)
	}
	empty := registry.Snapshot{Instances: []registry.Instance{}, Err: unavailable}
	unknown := registry.Snapshot{Err: unavailable}
	if empty.Clone().Instances == nil || unknown.Clone().Instances != nil {
		t.Fatal("snapshot lost the distinction between empty and unknown")
	}
}
