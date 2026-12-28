// Package registry defines service registration and discovery independently of storage and transport.
package registry

import (
	"context"
	"errors"
	"maps"
	"slices"
	"time"
)

// Standard administrative and health states reported on Instance.Status.
const (
	StatusUp       = "up"       // Instance is healthy and accepting traffic.
	StatusDown     = "down"     // Instance is unavailable or failed health checks.
	StatusDraining = "draining" // Instance is draining in-flight requests and must not receive new traffic.
)

// Sentinel errors returned by registry backends.
var (
	ErrClosed          = errors.New("registry: backend closed")
	ErrUnsupported     = errors.New("registry: operation not supported by backend")
	ErrOwnerLost       = errors.New("registry: key belongs to another publisher")
	ErrInvalidInstance = errors.New("registry: invalid instance")
	ErrInvalidScope    = errors.New("registry: invalid scope")
)

// Protocol selects the wire format and service namespace of a service.
type Protocol string

const (
	HTTP Protocol = "http" // HTTP endpoints consumed by gateway and SDK clients.
	GRPC Protocol = "grpc" // Direct gRPC endpoints consumed by service clients.
)

// Scope identifies one service, or an entire protocol namespace when Name is empty in a query.
type Scope struct {
	Namespace string // Empty selects the protocol's default namespace.
	Protocol  Protocol
	Name      string // Logical discovery name, independent of a protobuf service name.
}

// Instance describes one published endpoint.
type Instance struct {
	Scope
	ID           string // Stable for the lifetime of the registration.
	Address      string // Reachable host:port, including brackets for IPv6.
	HTTPHost     string // Original host in a discovered HTTP record, including legacy IPv6 brackets.
	Version      string
	Status       string // Administrative state. An available instance is "up".
	Weight       int
	RegisteredAt time.Time // Initial publication time, retained on recovery.
	Env          string
	Tags         []string
	Metadata     map[string]string // HTTP instance metadata.
	Properties   map[string]string // gRPC service properties.
}

// Clone returns an instance with independently owned tags and metadata.
func (i Instance) Clone() Instance {
	i.Tags = slices.Clone(i.Tags)
	i.Metadata = maps.Clone(i.Metadata)
	i.Properties = maps.Clone(i.Properties)
	return i
}

// Snapshot is a complete view. Err marks stale data after a source failure.
// An empty, non-nil Instances slice means a previous synchronization confirmed
// zero endpoints. Nil with Err means the source has no cached view to offer.
type Snapshot struct {
	Instances []Instance
	Err       error
}

// Clone returns a snapshot whose instances the recipient can modify.
func (s Snapshot) Clone() Snapshot {
	s.Instances = slices.Clone(s.Instances)
	for j := range s.Instances {
		s.Instances[j] = s.Instances[j].Clone()
	}
	return s
}

// RegisterOptions describes per-instance lifecycle observers and probes.
type RegisterOptions struct {
	OnChange       func(Instance)              // Receives the externally observed state.
	HealthCheck    func(context.Context) error // A failing probe withdraws the key.
	HealthInterval time.Duration               // Time between health checks.
}

// RegisterOption configures one registration before its first write.
type RegisterOption func(*RegisterOptions)

// WithOnChange receives observed state until the registration stops. A slow
// callback may see several updates coalesced into the latest state.
func WithOnChange(f func(Instance)) RegisterOption {
	return func(o *RegisterOptions) { o.OnChange = f }
}

// WithHealthCheck configures a periodic health probe for the registered instance.
func WithHealthCheck(f func(context.Context) error, interval time.Duration) RegisterOption {
	return func(o *RegisterOptions) { o.HealthCheck = f; o.HealthInterval = interval }
}

// Registrar publishes an instance. The context bounds initial publication.
// A successful handle continues renewing after that context expires.
type Registrar interface {
	Register(context.Context, Instance, ...RegisterOption) (Registration, error)
}

// Registration owns one publication. Stop prevents future renewal and retries.
// Revoke stops the handle and withdraws its own lease within the caller's budget.
type Registration interface {
	Update(context.Context, Instance) error
	Stop()
	Revoke(context.Context) error
}

// Discovery resolves a scope. The context bounds initial synchronization.
type Discovery interface {
	Subscribe(context.Context, Scope) (Subscription, error)
}

// Subscription delivers the initial view and subsequent complete snapshots.
// Consumers treat published snapshots as read-only. Close releases this subscription.
type Subscription interface {
	Initial() Snapshot
	Updates() <-chan Snapshot
	Close()
}

// Pinger is optionally implemented by backends that support lightweight readiness checks.
type Pinger interface {
	Ping(context.Context) error
}
