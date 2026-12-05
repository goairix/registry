package etcd

import (
	"encoding/json"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/goairix/registry"
)

type httpRecord struct {
	ID           string            `json:"id"`
	ServiceName  string            `json:"service_name"`
	Host         string            `json:"host"`
	Port         int               `json:"port"`
	Weight       int               `json:"weight"`
	Version      string            `json:"version,omitempty"`
	Status       string            `json:"status"`
	RegisteredAt string            `json:"registered_at"`
	Metadata     map[string]string `json:"metadata,omitempty"`
}

type grpcRecord struct {
	ID           string            `json:"instance_id"`
	ServiceName  string            `json:"service_name"`
	Address      string            `json:"address"`
	Env          string            `json:"env"`
	Version      string            `json:"version"`
	Tags         []string          `json:"tags"`
	Properties   map[string]string `json:"properties"`
	Weight       int               `json:"weight"`
	Status       string            `json:"status"`
	RegisterTime int64             `json:"register_time"`
}

func validHost(host string) bool {
	if _, err := netip.ParseAddr(host); err == nil {
		return true
	}
	host = strings.TrimSuffix(host, ".")
	if len(host) > 253 {
		return false
	}
	for _, label := range strings.Split(host, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, r := range label {
			if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_') {
				return false
			}
		}
	}
	return true
}

func endpoint(addr string) (string, int, error) {
	host, p, err := net.SplitHostPort(addr)
	port, e := strconv.ParseUint(p, 10, 16)
	if err != nil || e != nil || port == 0 || !validHost(host) {
		return "", 0, fmt.Errorf("invalid endpoint %q", addr)
	}
	return host, int(port), nil
}

func encode(v registry.Instance) ([]byte, error) {
	if !validSegment(v.Name) || !validSegment(v.ID) {
		return nil, fmt.Errorf("invalid instance name %q or ID %q", v.Name, v.ID)
	}
	host, port, err := endpoint(v.Address)
	if err != nil {
		return nil, err
	}
	switch v.Protocol {
	case registry.HTTP:
		// Legacy gateways concatenate host and port, so IPv6 literals require brackets on the wire.
		if strings.Contains(host, ":") {
			host = "[" + host + "]"
		}
		timestamp := ""
		if !v.RegisteredAt.IsZero() {
			timestamp = v.RegisteredAt.Format(time.RFC3339Nano)
		}
		return json.Marshal(httpRecord{v.ID, v.Name, host, port, v.Weight, v.Version, v.Status, timestamp, v.Metadata})
	case registry.GRPC:
		return json.Marshal(grpcRecord{v.ID, v.Name, v.Address, v.Env, v.Version, v.Tags, v.Properties, v.Weight, v.Status, v.RegisteredAt.Unix()})
	default:
		return nil, fmt.Errorf("unsupported registry protocol %q", v.Protocol)
	}
}

func decode(scope registry.Scope, key string, data []byte) (registry.Instance, error) {
	v := registry.Instance{Scope: scope}
	dir, err := prefix(scope)
	if err != nil {
		return v, err
	}
	rel, ok := strings.CutPrefix(key, dir)
	name, id, split := strings.Cut(rel, "/")
	if !ok || !split || !validSegment(name) || !validSegment(id) || scope.Name != "" && name != scope.Name {
		return v, fmt.Errorf("unexpected instance key %q", key)
	}
	v.ID, v.Name = id, name
	var recordName, recordID string
	switch scope.Protocol {
	case registry.HTTP:
		var r httpRecord
		if err := json.Unmarshal(data, &r); err != nil {
			return v, err
		}
		host := r.Host
		if len(host) > 2 && host[0] == '[' && host[len(host)-1] == ']' {
			if addr, e := netip.ParseAddr(host[1 : len(host)-1]); e == nil && addr.Is6() {
				host = host[1 : len(host)-1]
			}
		}
		if !validHost(host) || r.Port < 1 || r.Port > 65535 {
			return v, fmt.Errorf("invalid HTTP endpoint %q port %d", r.Host, r.Port)
		}
		recordName, recordID = r.ServiceName, r.ID
		v.HTTPHost = r.Host
		v.Address = net.JoinHostPort(host, strconv.Itoa(r.Port))
		v.Status, v.Weight, v.Version, v.Metadata = r.Status, r.Weight, r.Version, r.Metadata
		if v.Status == "" {
			v.Status = "up"
		}
		if r.RegisteredAt != "" {
			v.RegisteredAt, err = time.Parse(time.RFC3339Nano, r.RegisteredAt)
			if err != nil {
				return v, err
			}
		}
	case registry.GRPC:
		var r grpcRecord
		if err := json.Unmarshal(data, &r); err != nil {
			return v, err
		}
		if _, _, err := endpoint(r.Address); err != nil {
			return v, err
		}
		recordName, recordID = r.ServiceName, r.ID
		v.Address, v.Status, v.Weight, v.Version = r.Address, r.Status, r.Weight, r.Version
		v.Env, v.Tags, v.Properties = r.Env, r.Tags, r.Properties
		v.RegisteredAt = time.Unix(r.RegisterTime, 0).UTC()
	}
	if recordName != "" && recordName != name || recordID != "" && recordID != id {
		return v, fmt.Errorf("record identity does not match key %q", key)
	}
	return v, nil
}
