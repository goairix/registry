// Package grpc connects a registry discovery source to a gRPC ClientConn.
package grpc

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/goairix/registry"
	"google.golang.org/grpc/resolver"
)

type builder struct {
	discovery registry.Discovery
	namespace string
	weight    func(resolver.Endpoint, int) resolver.Endpoint
}

// NewBuilder creates a connection-local resolver builder. Install it with
// grpc.WithResolvers. A nil weight writer leaves endpoint attributes unset.
func NewBuilder(discovery registry.Discovery, namespace string, weight func(resolver.Endpoint, int) resolver.Endpoint) resolver.Builder {
	return &builder{discovery: discovery, namespace: namespace, weight: weight}
}

func (*builder) Scheme() string { return "goairix" }

type subscriptionResolver struct {
	cancel context.CancelFunc
	done   chan struct{}
}

func (b *builder) Build(target resolver.Target, conn resolver.ClientConn, _ resolver.BuildOptions) (resolver.Resolver, error) {
	name := target.Endpoint()
	if b.discovery == nil || name == "" {
		return nil, errors.New("registry resolver requires a discovery source and service name")
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &subscriptionResolver{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(r.done)
		b.watch(ctx, registry.Scope{Namespace: b.namespace, Protocol: registry.GRPC, Name: name}, conn)
	}()
	return r, nil
}

// Watch-based discovery supplies future snapshots without polling hints.
func (*subscriptionResolver) ResolveNow(resolver.ResolveNowOptions) {}
func (r *subscriptionResolver) Close()                              { r.cancel(); <-r.done }

func (b *builder) watch(ctx context.Context, scope registry.Scope, conn resolver.ClientConn) {
	delay := 100 * time.Millisecond
	for ctx.Err() == nil {
		sub, err := b.discovery.Subscribe(ctx, scope)
		if err == nil {
			delay = 100 * time.Millisecond
			b.publish(sub.Initial(), conn)
			closedUnexpectedly := false
			for !closedUnexpectedly {
				select {
				case <-ctx.Done():
					sub.Close()
					return
				case snapshot, ok := <-sub.Updates():
					if !ok {
						sub.Close()
						if ctx.Err() != nil {
							return
						}
						conn.ReportError(errors.New("registry subscription closed"))
						closedUnexpectedly = true
						break
					}
					b.publish(snapshot, conn)
				}
			}
		} else {
			if ctx.Err() != nil {
				return
			}
			conn.ReportError(fmt.Errorf("subscribe to %s: %w", scope.Name, err))
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		delay = min(2*delay, 5*time.Second)
	}
}

func (b *builder) publish(snapshot registry.Snapshot, conn resolver.ClientConn) {
	// A shared Watch can already have cached endpoints when this ClientConn
	// joins it. Apply the last synchronized set (including an empty set) even
	// when the same snapshot also reports an outage.
	if snapshot.Err != nil {
		defer conn.ReportError(snapshot.Err)
		if snapshot.Instances == nil {
			return
		}
	}
	endpoints := make([]resolver.Endpoint, 0, len(snapshot.Instances))
	for _, inst := range snapshot.Instances {
		if inst.Status != registry.StatusUp {
			continue
		}
		ep := resolver.Endpoint{Addresses: []resolver.Address{{Addr: inst.Address}}}
		if b.weight != nil {
			ep = b.weight(ep, inst.Weight)
		}
		endpoints = append(endpoints, ep)
	}
	// An authoritative empty set also goes to the balancer so it retires its old connections.
	if err := conn.UpdateState(resolver.State{Endpoints: endpoints}); err != nil && len(endpoints) > 0 {
		conn.ReportError(err)
	}
}
