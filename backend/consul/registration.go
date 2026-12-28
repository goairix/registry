package consul

import (
	"context"
	"fmt"
	"maps"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/goairix/registry"
	consulapi "github.com/hashicorp/consul/api"
)

type registration struct {
	b       *Backend
	key     regKey
	checkID string
	opts    registry.RegisterOptions
	ctx     context.Context
	stop    context.CancelFunc
	done    chan struct{}

	opMu      sync.Mutex // Serializes Update and Revoke to prevent post-revoke resurrection.
	mu        sync.Mutex
	inst      registry.Instance
	unhealthy bool
}

func validSegment(s string) bool {
	if s == "" || s == "." || s == ".." {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c <= 0x20 || c == 0x7f || c == '/' || c == '\\' || c == '?' || c == '#' || c == '%' {
			return false
		}
	}
	return true
}

func splitEndpoint(addr string) (string, int, error) {
	host, p, err := net.SplitHostPort(addr)
	if err != nil {
		return "", 0, fmt.Errorf("invalid endpoint %q: %w", addr, err)
	}
	port, err := strconv.ParseUint(p, 10, 16)
	if err != nil || port == 0 {
		return "", 0, fmt.Errorf("invalid port in %q", addr)
	}
	if strings.TrimSpace(host) == "" {
		return "", 0, fmt.Errorf("empty host in %q", addr)
	}
	if _, err := netip.ParseAddr(host); err != nil {
		trimmed := strings.TrimSuffix(host, ".")
		if len(trimmed) == 0 || len(trimmed) > 253 {
			return "", 0, fmt.Errorf("invalid host %q", host)
		}
		for label := range strings.SplitSeq(trimmed, ".") {
			if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
				return "", 0, fmt.Errorf("invalid host %q", host)
			}
			for _, r := range label {
				if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_') {
					return "", 0, fmt.Errorf("invalid host %q", host)
				}
			}
		}
	}
	return host, int(port), nil
}

// Register publishes an instance to Consul Agent with a TTL check and automatic heartbeat renewal.
func (b *Backend) Register(ctx context.Context, i registry.Instance, opts ...registry.RegisterOption) (registry.Registration, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	i = i.Clone()
	if !validSegment(i.Name) || !validSegment(i.ID) {
		return nil, fmt.Errorf("%w: invalid name %q or ID %q", registry.ErrInvalidInstance, i.Name, i.ID)
	}
	if i.Protocol != "" && i.Protocol != registry.HTTP && i.Protocol != registry.GRPC {
		return nil, fmt.Errorf("%w: unsupported protocol %q", registry.ErrInvalidScope, i.Protocol)
	}
	if i.Protocol == "" {
		i.Protocol = registry.HTTP
	}
	if _, _, err := splitEndpoint(i.Address); err != nil {
		return nil, fmt.Errorf("%w: %w", registry.ErrInvalidInstance, err)
	}
	if i.Weight <= 0 {
		i.Weight = 1
	}
	if i.Status == "" {
		i.Status = registry.StatusUp
	}
	if i.RegisteredAt.IsZero() {
		i.RegisteredAt = time.Now().UTC()
	}

	var ro registry.RegisterOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&ro)
		}
	}
	if ro.HealthInterval <= 0 {
		ro.HealthInterval = 5 * time.Second
	}

	b.registerMu.Lock()
	defer b.registerMu.Unlock()

	key := regKey{namespace: b.effectiveNamespace(i.Namespace), name: i.Name, id: i.ID}
	b.mu.Lock()
	if err := b.ctx.Err(); err != nil {
		b.mu.Unlock()
		return nil, fmt.Errorf("%w: %w", registry.ErrClosed, err)
	}
	prev := b.registrations[key]
	if prev != nil {
		delete(b.registrations, key)
	}
	b.mu.Unlock()

	if prev != nil {
		prev.Stop()
		<-prev.done
		// Drain any in-flight prev.Update before publishing the replacement.
		prev.opMu.Lock()
		prev.opMu.Unlock()
	}

	regReq, err := b.buildRegistration(i)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", registry.ErrInvalidInstance, err)
	}
	regCtx, regCancel := context.WithTimeout(ctx, b.cfg.timeout)
	err = b.client.Agent().ServiceRegisterOpts(regReq, consulapi.ServiceRegisterOpts{}.WithContext(regCtx))
	regCancel()
	if err != nil {
		return nil, fmt.Errorf("register consul service %q: %w", i.Name, err)
	}

	checkID := "service:" + i.ID
	ttlCtx, ttlCancel := context.WithTimeout(ctx, b.cfg.timeout)
	err = b.updateTTLStatus(ttlCtx, key.namespace, checkID, i.Status, "registered")
	ttlCancel()
	if err != nil {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), b.cfg.timeout)
		_ = b.deregisterService(cleanCtx, key.namespace, i.ID)
		cleanCancel()
		return nil, fmt.Errorf("init consul TTL check for %q: %w", i.ID, err)
	}

	rCtx, rCancel := context.WithCancel(b.ctx)
	r := &registration{
		b:       b,
		key:     key,
		checkID: checkID,
		opts:    ro,
		ctx:     rCtx,
		stop:    rCancel,
		done:    make(chan struct{}),
		inst:    i,
	}

	b.mu.Lock()
	if err := b.ctx.Err(); err != nil {
		b.mu.Unlock()
		rCancel()
		close(r.done)
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), b.cfg.timeout)
		_ = b.deregisterService(cleanCtx, key.namespace, i.ID)
		cleanCancel()
		return nil, fmt.Errorf("%w: %w", registry.ErrClosed, err)
	}
	b.registrations[key] = r
	b.wg.Add(1)
	b.mu.Unlock()

	go r.keepaliveLoop()
	return r, nil
}

func (r *registration) Update(ctx context.Context, i registry.Instance) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	r.opMu.Lock()
	defer r.opMu.Unlock()

	if err := r.ctx.Err(); err != nil {
		return fmt.Errorf("%w: %w", registry.ErrClosed, err)
	}
	i = i.Clone()
	r.mu.Lock()
	cur := r.inst
	r.mu.Unlock()

	if i.Protocol == "" {
		i.Protocol = cur.Protocol
	}
	if i.Scope != cur.Scope || i.ID != cur.ID {
		return fmt.Errorf("%w: registration identity cannot change", registry.ErrInvalidInstance)
	}
	if _, _, err := splitEndpoint(i.Address); err != nil {
		return fmt.Errorf("%w: %w", registry.ErrInvalidInstance, err)
	}
	if i.Weight <= 0 {
		i.Weight = 1
	}
	if i.Status == "" {
		i.Status = registry.StatusUp
	}
	if i.RegisteredAt.IsZero() {
		i.RegisteredAt = cur.RegisteredAt
	}

	regReq, err := r.b.buildRegistration(i)
	if err != nil {
		return fmt.Errorf("%w: %w", registry.ErrInvalidInstance, err)
	}
	opCtx, opCancel := context.WithTimeout(ctx, r.b.cfg.timeout)
	defer opCancel()
	if err := r.b.client.Agent().ServiceRegisterOpts(regReq, consulapi.ServiceRegisterOpts{}.WithContext(opCtx)); err != nil {
		return fmt.Errorf("update consul service %q: %w", i.Name, err)
	}

	r.mu.Lock()
	r.inst = i
	unhealthy := r.unhealthy
	r.mu.Unlock()

	if unhealthy {
		return r.b.updateTTLRaw(opCtx, r.key.namespace, r.checkID, "unhealthy", consulapi.HealthCritical)
	}
	return r.b.updateTTLStatus(opCtx, r.key.namespace, r.checkID, i.Status, "updated")
}

func (r *registration) Stop() {
	r.stop()
}

func (r *registration) Revoke(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	r.Stop()
	select {
	case <-r.done:
	case <-ctx.Done():
		return ctx.Err()
	}

	r.opMu.Lock()
	defer r.opMu.Unlock()

	r.b.mu.Lock()
	owned := r.b.registrations[r.key] == r
	r.b.mu.Unlock()
	if !owned {
		return nil
	}

	deregCtx, cancel := context.WithTimeout(ctx, r.b.cfg.timeout)
	err := r.b.deregisterService(deregCtx, r.key.namespace, r.key.id)
	cancel()
	if err != nil {
		return fmt.Errorf("deregister consul service %q: %w", r.key.id, err)
	}

	r.b.mu.Lock()
	if r.b.registrations[r.key] == r {
		delete(r.b.registrations, r.key)
	}
	r.b.mu.Unlock()
	return nil
}

// probeHealth runs caller probes outside the renewal loop so a probe may safely call Close().
func (r *registration) probeHealth(changes chan<- error) {
	ticker := time.NewTicker(r.opts.HealthInterval)
	defer ticker.Stop()
	for {
		select {
		case <-r.ctx.Done():
			return
		case <-ticker.C:
			probeCtx, cancel := context.WithTimeout(r.ctx, min(r.b.cfg.timeout, r.opts.HealthInterval))
			err := r.opts.HealthCheck(probeCtx)
			cancel()
			select {
			case changes <- err:
			case <-r.ctx.Done():
				return
			}
		}
	}
}

func (r *registration) keepaliveLoop() {
	defer r.b.wg.Done()
	defer close(r.done)

	ttlInterval := max(r.b.cfg.ttl/3, time.Second)
	ttlTicker := time.NewTicker(ttlInterval)
	defer ttlTicker.Stop()

	var healthC <-chan error
	if r.opts.HealthCheck != nil {
		ch := make(chan error)
		healthC = ch
		go r.probeHealth(ch)
	}

	for {
		select {
		case <-r.ctx.Done():
			return
		case probeErr := <-healthC:
			r.opMu.Lock()
			if r.ctx.Err() != nil {
				r.opMu.Unlock()
				return
			}
			r.mu.Lock()
			r.unhealthy = probeErr != nil
			desired := r.inst.Status
			r.mu.Unlock()
			opCtx, cancel := context.WithTimeout(r.ctx, r.b.cfg.timeout)
			if probeErr != nil {
				_ = r.b.updateTTLRaw(opCtx, r.key.namespace, r.checkID, "health check failed: "+probeErr.Error(), consulapi.HealthCritical)
			} else {
				_ = r.b.updateTTLStatus(opCtx, r.key.namespace, r.checkID, desired, "health check passed")
			}
			cancel()
			r.opMu.Unlock()
		case <-ttlTicker.C:
			r.opMu.Lock()
			if r.ctx.Err() != nil {
				r.opMu.Unlock()
				return
			}
			r.mu.Lock()
			desired := r.inst.Status
			unhealthy := r.unhealthy
			r.mu.Unlock()
			opCtx, cancel := context.WithTimeout(r.ctx, r.b.cfg.timeout)
			if unhealthy {
				_ = r.b.updateTTLRaw(opCtx, r.key.namespace, r.checkID, "unhealthy", consulapi.HealthCritical)
			} else {
				_ = r.b.updateTTLStatus(opCtx, r.key.namespace, r.checkID, desired, "ttl heartbeat")
			}
			cancel()
			r.opMu.Unlock()
		}
	}
}

func (b *Backend) buildRegistration(i registry.Instance) (*consulapi.AgentServiceRegistration, error) {
	host, port, err := splitEndpoint(i.Address)
	if err != nil {
		return nil, err
	}
	meta := make(map[string]string)
	maps.Copy(meta, i.Properties)
	maps.Copy(meta, i.Metadata)
	meta["status"] = i.Status
	meta["weight"] = strconv.Itoa(i.Weight)
	if i.Protocol != "" {
		meta["protocol"] = string(i.Protocol)
	}
	if i.Version != "" {
		meta["version"] = i.Version
	}
	if i.Env != "" {
		meta["env"] = i.Env
	}
	if !i.RegisteredAt.IsZero() {
		meta["registered_at"] = i.RegisteredAt.Format(time.RFC3339Nano)
	}

	tags := slices.Clone(i.Tags)
	if b.cfg.tag != "" && !slices.Contains(tags, b.cfg.tag) {
		tags = append(tags, b.cfg.tag)
	}
	deregisterAfter := max(b.cfg.ttl*3, 30*time.Second)

	return &consulapi.AgentServiceRegistration{
		ID:        i.ID,
		Name:      i.Name,
		Address:   host,
		Port:      port,
		Namespace: b.effectiveNamespace(i.Namespace),
		Tags:      tags,
		Meta:      meta,
		Weights:   &consulapi.AgentWeights{Passing: i.Weight, Warning: 1},
		Check: &consulapi.AgentServiceCheck{
			CheckID:                        "service:" + i.ID,
			TTL:                            b.cfg.ttl.String(),
			DeregisterCriticalServiceAfter: deregisterAfter.String(),
		},
	}, nil
}

func (b *Backend) updateTTLStatus(ctx context.Context, ns, checkID, status, note string) error {
	consulStatus := consulapi.HealthPassing
	if status != registry.StatusUp {
		consulStatus = consulapi.HealthCritical
	}
	return b.updateTTLRaw(ctx, ns, checkID, note, consulStatus)
}

func (b *Backend) updateTTLRaw(ctx context.Context, ns, checkID, note, consulStatus string) error {
	q := (&consulapi.QueryOptions{Namespace: ns}).WithContext(ctx)
	return b.client.Agent().UpdateTTLOpts(checkID, note, consulStatus, q)
}

func (b *Backend) deregisterService(ctx context.Context, ns, id string) error {
	q := (&consulapi.QueryOptions{Namespace: ns}).WithContext(ctx)
	return b.client.Agent().ServiceDeregisterOpts(id, q)
}
