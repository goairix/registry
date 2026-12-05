package etcd

import (
	"encoding/json"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/goairix/registry"
)

func TestCodecLegacyValues(t *testing.T) {
	for _, tc := range []struct {
		protocol                       registry.Protocol
		namespace, key, value, address string
	}{
		{registry.HTTP, "", "/services/files/one", `{"id":"one","service_name":"files","host":"localhost","port":8080,"weight":3,"version":"v1","status":"up","registered_at":"2026-12-01T00:00:00Z","metadata":{"env":"dev"}}`, "localhost:8080"},
		{registry.GRPC, "/app/", "/app/files/one", `{"instance_id":"one","service_name":"files","address":"[::1]:50051","env":"dev","version":"v1","tags":["blue"],"properties":{"zone":"a"},"weight":9,"status":"down","register_time":1796083200}`, "[::1]:50051"},
	} {
		s := registry.Scope{Protocol: tc.protocol, Namespace: tc.namespace}
		got, err := decode(s, tc.key, []byte(tc.value))
		if err != nil || got.Address != tc.address || got.ID != "one" || got.Name != "files" {
			t.Fatalf("read %s: %+v %v", tc.key, got, err)
		}
		data, err := encode(got)
		if err != nil {
			t.Fatal(err)
		}
		var legacy, encoded map[string]any
		if err := json.Unmarshal([]byte(tc.value), &legacy); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(data, &encoded); err != nil {
			t.Fatal(err)
		}
		a, _ := json.Marshal(legacy)
		b, _ := json.Marshal(encoded)
		if string(a) != string(b) {
			t.Fatalf("wire format: got %s want %s", b, a)
		}
	}
	got, err := decode(registry.Scope{Protocol: registry.HTTP}, "/services/files/one", []byte(`{"host":"localhost","port":65535}`))
	if err != nil || got.Status != "up" || !got.RegisteredAt.Equal(time.Time{}) {
		t.Fatalf("legacy HTTP defaults: %+v %v", got, err)
	}
}

func TestCodecValidation(t *testing.T) {
	h := registry.Scope{Protocol: registry.HTTP}
	g := registry.Scope{Protocol: registry.GRPC}
	for _, tc := range []struct {
		s         registry.Scope
		key, json string
	}{
		{h, "/services/s/1", `{"address":"localhost:80"}`},
		{g, "/grpc/s/1", `{"host":"localhost","port":80}`},
		{h, "/services/s/1", `{"host":"bad host","port":80}`},
		{h, "/services/s/1", `{"host":"localhost","port":0}`},
		{h, "/services/s/1", `{"host":"localhost","port":65536}`},
		{g, "/grpc/s/1", `{"address":"localhost:65536"}`},
		{g, "/grpc/s/1", `{"address":":123"}`},
		{h, "/services/s/1/extra", `{"host":"localhost","port":80}`},
		{h, "/services//1", `{"host":"localhost","port":80}`},
		{h, "/services/s/", `{"host":"localhost","port":80}`},
	} {
		if _, err := decode(tc.s, tc.key, []byte(tc.json)); err == nil {
			t.Errorf("accepted %s %s", tc.key, tc.json)
		}
	}
}

func TestCodecHTTPIPv6Hosts(t *testing.T) {
	for _, host := range []string{"::1", "[::1]", "fe80::1%en0", "[fe80::1%en0]"} {
		scope := registry.Scope{Protocol: registry.HTTP}
		got, err := decode(scope, "/services/s/i", fmt.Appendf(nil, `{"host":"%s","port":81}`, host))
		if err != nil {
			t.Fatal(err)
		}
		if got.HTTPHost != host {
			t.Errorf("old SDK host changed from %q to %q", host, got.HTTPHost)
		}
		want := net.JoinHostPort(strings.Trim(host, "[]"), "81")
		if got.Address != want {
			t.Errorf("host %q: got %q want %q", host, got.Address, want)
		}
		data, err := encode(got)
		if err != nil {
			t.Fatal(err)
		}
		var legacy httpRecord
		if err := json.Unmarshal(data, &legacy); err != nil {
			t.Fatal(err)
		}
		// The legacy gateway joins these fields with Sprintf, not net.JoinHostPort.
		if oldAddr := fmt.Sprintf("%s:%d", legacy.Host, legacy.Port); oldAddr != want {
			t.Errorf("legacy gateway got %q, want %q", oldAddr, want)
		}
	}
	for _, host := range []string{"[localhost]", "[::1", "::1]", "[[::1]]", "[127.0.0.1]"} {
		if _, err := decode(registry.Scope{Protocol: registry.HTTP}, "/services/s/i", fmt.Appendf(nil, `{"host":"%s","port":80}`, host)); err == nil {
			t.Errorf("accepted %q", host)
		}
	}
}
