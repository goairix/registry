package nacos

import (
	"context"
	"fmt"
	"maps"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/goairix/registry"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"
)

type registration struct {
	b    *Backend
	key  regKey
	opts registry.RegisterOptions
	ctx  context.Context
	stop context.CancelFunc
	done chan struct{}

	opMu        sync.Mutex // Serializes Update and Revoke to prevent post-revoke resurrection.
	mu          sync.Mutex
	inst        registry.Instance
	unhealthy   bool
	lastEnabled bool
}

func validSegment(s string) bool {
	if s == "" || s == "." || s == ".." || strings.Contains(s, "@@") {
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

// Register publishes an ephemeral instance to Nacos with optional health probing.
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

	key := regKey{group: b.effectiveGroup(i.Namespace), name: i.Name, id: i.ID}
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

	var prevInst *registry.Instance
	if prev != nil {
		prev.Stop()
		<-prev.done
		prev.opMu.Lock()
		prev.mu.Lock()
		cp := prev.inst.Clone()
		prevInst = &cp
		prev.mu.Unlock()
		prev.opMu.Unlock()
	}

	regParam, err := b.buildRegisterParam(i, i.Status == registry.StatusUp)
	if err != nil {
		if prevInst != nil {
			if dp, derr := b.buildDeregisterParam(*prevInst); derr == nil {
				_, _ = b.client.DeregisterInstance(dp)
			}
		}
		return nil, fmt.Errorf("%w: %w", registry.ErrInvalidInstance, err)
	}
	ok, err := b.client.RegisterInstance(regParam)
	if err != nil || !ok {
		if prevInst != nil {
			if dp, derr := b.buildDeregisterParam(*prevInst); derr == nil {
				_, _ = b.client.DeregisterInstance(dp)
			}
		}
		if err != nil {
			return nil, fmt.Errorf("register nacos service %q: %w", i.Name, err)
		}
		return nil, fmt.Errorf("register nacos service %q returned false", i.Name)
	}
	// If re-registering the same ID with a new address, deregister the old (Ip, Port) to prevent ghost instances.
	if prevInst != nil && prevInst.Address != i.Address {
		if dp, derr := b.buildDeregisterParam(*prevInst); derr == nil {
			_, _ = b.client.DeregisterInstance(dp)
		}
	}

	rCtx, rCancel := context.WithCancel(b.ctx)
	r := &registration{
		b:           b,
		key:         key,
		opts:        ro,
		ctx:         rCtx,
		stop:        rCancel,
		done:        make(chan struct{}),
		inst:        i,
		lastEnabled: i.Status == registry.StatusUp,
	}

	var startHealth bool
	b.mu.Lock()
	if err := b.ctx.Err(); err != nil {
		b.mu.Unlock()
		rCancel()
		close(r.done)
		if dp, derr := b.buildDeregisterParam(i); derr == nil {
			_, _ = b.client.DeregisterInstance(dp)
		}
		return nil, fmt.Errorf("%w: %w", registry.ErrClosed, err)
	}
	b.registrations[key] = r
	if ro.HealthCheck != nil {
		b.wg.Add(1)
		startHealth = true
	} else {
		close(r.done)
	}
	b.mu.Unlock()

	if startHealth {
		go r.healthLoop()
	}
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
	cur := r.inst.Clone()
	unhealthy := r.unhealthy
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

	enable := i.Status == registry.StatusUp && !unhealthy
	if i.Address != cur.Address {
		// Nacos keys ephemeral instances by (ServiceName, GroupName, ClusterName, Ip, Port).
		// Register the new endpoint first, then deregister the old one to avoid leaks.
		regParam, err := r.b.buildRegisterParam(i, enable)
		if err != nil {
			return fmt.Errorf("%w: %w", registry.ErrInvalidInstance, err)
		}
		ok, err := r.b.client.RegisterInstance(regParam)
		if err != nil {
			return fmt.Errorf("register updated nacos endpoint for %q: %w", i.Name, err)
		}
		if !ok {
			return fmt.Errorf("register updated nacos endpoint for %q returned false", i.Name)
		}
		if dp, derr := r.b.buildDeregisterParam(cur); derr == nil {
			_, _ = r.b.client.DeregisterInstance(dp)
		}
	} else {
		param, err := r.b.buildUpdateParam(i, enable)
		if err != nil {
			return fmt.Errorf("%w: %w", registry.ErrInvalidInstance, err)
		}
		ok, err := r.b.client.UpdateInstance(param)
		if err != nil {
			return fmt.Errorf("update nacos service %q: %w", i.Name, err)
		}
		if !ok {
			return fmt.Errorf("update nacos service %q returned false", i.Name)
		}
	}

	r.mu.Lock()
	r.inst = i
	r.lastEnabled = enable
	r.mu.Unlock()
	return nil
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

	r.mu.Lock()
	inst := r.inst.Clone()
	r.mu.Unlock()

	dp, err := r.b.buildDeregisterParam(inst)
	if err != nil {
		return err
	}
	if _, err := r.b.client.DeregisterInstance(dp); err != nil {
		return fmt.Errorf("deregister nacos service %q: %w", inst.Name, err)
	}

	r.b.mu.Lock()
	if r.b.registrations[r.key] == r {
		delete(r.b.registrations, r.key)
	}
	r.b.mu.Unlock()
	return nil
}

func (r *registration) probeHealth(changes chan<- bool) {
	ticker := time.NewTicker(r.opts.HealthInterval)
	defer ticker.Stop()
	for {
		select {
		case <-r.ctx.Done():
			return
		case <-ticker.C:
			probeCtx, cancel := context.WithTimeout(r.ctx, min(r.b.cfg.timeout, r.opts.HealthInterval))
			ok := r.opts.HealthCheck(probeCtx) == nil
			cancel()
			select {
			case changes <- ok:
			case <-r.ctx.Done():
				return
			}
		}
	}
}

func (r *registration) healthLoop() {
	defer r.b.wg.Done()
	defer close(r.done)

	ch := make(chan bool)
	go r.probeHealth(ch)

	for {
		select {
		case <-r.ctx.Done():
			return
		case healthy := <-ch:
			r.opMu.Lock()
			if r.ctx.Err() != nil {
				r.opMu.Unlock()
				return
			}
			r.mu.Lock()
			r.unhealthy = !healthy
			desiredUp := r.inst.Status == registry.StatusUp
			lastEnabled := r.lastEnabled
			instCopy := r.inst.Clone()
			r.mu.Unlock()

			wantEnabled := healthy && desiredUp
			if wantEnabled != lastEnabled {
				if param, err := r.b.buildUpdateParam(instCopy, wantEnabled); err == nil {
					if ok, upErr := r.b.client.UpdateInstance(param); upErr == nil && ok {
						r.mu.Lock()
						r.lastEnabled = wantEnabled
						r.mu.Unlock()
					}
				}
			}
			r.opMu.Unlock()
		}
	}
}

func (b *Backend) buildMetadata(i registry.Instance) map[string]string {
	meta := make(map[string]string)
	maps.Copy(meta, i.Properties)
	maps.Copy(meta, i.Metadata)
	meta["instance_id"] = i.ID
	meta["status"] = i.Status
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
	return meta
}

func (b *Backend) buildRegisterParam(i registry.Instance, enable bool) (vo.RegisterInstanceParam, error) {
	host, port, err := splitEndpoint(i.Address)
	if err != nil {
		return vo.RegisterInstanceParam{}, err
	}
	return vo.RegisterInstanceParam{
		Ip:          host,
		Port:        uint64(port),
		ServiceName: i.Name,
		GroupName:   b.effectiveGroup(i.Namespace),
		ClusterName: b.cfg.clusterName,
		Weight:      float64(i.Weight),
		Enable:      enable,
		Healthy:     true,
		Ephemeral:   true,
		Metadata:    b.buildMetadata(i),
	}, nil
}

func (b *Backend) buildUpdateParam(i registry.Instance, enable bool) (vo.UpdateInstanceParam, error) {
	host, port, err := splitEndpoint(i.Address)
	if err != nil {
		return vo.UpdateInstanceParam{}, err
	}
	return vo.UpdateInstanceParam{
		Ip:          host,
		Port:        uint64(port),
		ServiceName: i.Name,
		GroupName:   b.effectiveGroup(i.Namespace),
		ClusterName: b.cfg.clusterName,
		Weight:      float64(i.Weight),
		Enable:      enable,
		Ephemeral:   true,
		Metadata:    b.buildMetadata(i),
	}, nil
}

func (b *Backend) buildDeregisterParam(i registry.Instance) (vo.DeregisterInstanceParam, error) {
	host, port, err := splitEndpoint(i.Address)
	if err != nil {
		return vo.DeregisterInstanceParam{}, err
	}
	return vo.DeregisterInstanceParam{
		Ip:          host,
		Port:        uint64(port),
		ServiceName: i.Name,
		GroupName:   b.effectiveGroup(i.Namespace),
		Cluster:     b.cfg.clusterName,
		Ephemeral:   true,
	}, nil
}
