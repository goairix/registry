package registry_test

import (
	"github.com/goairix/registry"
	"testing"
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
