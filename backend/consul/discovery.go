package consul

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/goairix/registry"
	consulapi "github.com/hashicorp/consul/api"
)

type watchGroup struct {
	b          *Backend
	scope      registry.Scope
	ctx        context.Context
	cancel     context.CancelFunc
	subs       map[*subscription]struct{}
	snapshot   *registry.Snapshot
	initialErr error
	ready      chan struct{}
}

type subscription struct {
	group   *watchGroup
	initial registry.Snapshot
	updates chan registry.Snapshot
}

func (s *subscription) Initial() registry.Snapshot        { return s.initial.Clone() }
func (s *subscription) Updates() <-chan registry.Snapshot { return s.updates }
func (s *subscription) Close() {
	b, g := s.group.b, s.group
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := g.subs[s]; !ok {
		return
	}
	close(s.updates)
	delete(g.subs, s)
	if len(g.subs) == 0 {
		if b.groups[g.scope] == g {
			delete(b.groups, g.scope)
		}
		g.cancel()
	}
}

// Subscribe resolves a single service or all services in the Consul namespace and streams snapshots.
func (b *Backend) Subscribe(ctx context.Context, scope registry.Scope) (registry.Subscription, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if scope.Protocol != "" && scope.Protocol != registry.HTTP && scope.Protocol != registry.GRPC {
		return nil, fmt.Errorf("%w: unsupported protocol %q", registry.ErrInvalidScope, scope.Protocol)
	}
	if scope.Protocol == "" {
		scope.Protocol = registry.HTTP
	}
	if scope.Name != "" && !validSegment(scope.Name) {
		return nil, fmt.Errorf("%w: invalid service name %q", registry.ErrInvalidScope, scope.Name)
	}

	b.mu.Lock()
	if err := b.ctx.Err(); err != nil {
		b.mu.Unlock()
		return nil, fmt.Errorf("%w: %w", registry.ErrClosed, err)
	}
	g := b.groups[scope]
	if g == nil {
		worker, cancel := context.WithCancel(b.ctx)
		g = &watchGroup{
			b:      b,
			scope:  scope,
			ctx:    worker,
			cancel: cancel,
			subs:   make(map[*subscription]struct{}),
			ready:  make(chan struct{}),
		}
		b.groups[scope] = g
		b.wg.Go(g.run)
	}
	s := &subscription{group: g, updates: make(chan registry.Snapshot, 1)}
	if g.snapshot != nil {
		s.initial = g.snapshot.Clone()
	}
	g.subs[s] = struct{}{}
	b.mu.Unlock()

	select {
	case <-g.ready:
	case <-ctx.Done():
	case <-b.ctx.Done():
	}

	b.mu.Lock()
	err := errors.Join(ctx.Err(), g.initialErr)
	if bErr := b.ctx.Err(); bErr != nil {
		err = errors.Join(err, fmt.Errorf("%w: %w", registry.ErrClosed, bErr))
	}
	b.mu.Unlock()
	if err != nil {
		s.Close()
		return nil, err
	}
	return s, nil
}

func (g *watchGroup) publish(next registry.Snapshot) {
	g.b.mu.Lock()
	defer g.b.mu.Unlock()
	if g.ctx.Err() != nil {
		return
	}
	first := g.snapshot == nil
	if !first && snapshotsEqual(*g.snapshot, next) {
		return
	}
	g.snapshot = &next
	for s := range g.subs {
		if first {
			s.initial = next.Clone()
			continue
		}
		select {
		case <-s.updates:
		default:
		}
		s.updates <- next.Clone()
	}
	if first {
		g.initialErr = next.Err
		close(g.ready)
	}
}

func (g *watchGroup) run() {
	defer func() {
		b := g.b
		b.mu.Lock()
		defer b.mu.Unlock()
		for s := range g.subs {
			close(s.updates)
			delete(g.subs, s)
		}
		if b.groups[g.scope] == g {
			delete(b.groups, g.scope)
		}
	}()

	var (
		last      registry.Snapshot
		lastIndex uint64
		first     = true
		backoff   = 500 * time.Millisecond
	)
	const maxBackoff = 15 * time.Second

	for g.ctx.Err() == nil {
		syncCtx := g.ctx
		var cancel context.CancelFunc
		if first {
			syncCtx, cancel = context.WithTimeout(g.ctx, g.b.cfg.timeout)
		}
		instances, nextIndex, err := g.syncOnce(syncCtx, lastIndex, first)
		if cancel != nil {
			cancel()
		}
		if g.ctx.Err() != nil {
			return
		}
		if err == nil {
			last = registry.Snapshot{Instances: instances}
			lastIndex = nextIndex
			backoff = 500 * time.Millisecond
			g.publish(last)
			first = false
			if !sleepContext(g.ctx, g.b.cfg.refreshInterval) {
				return
			}
			continue
		}

		last.Err = err
		g.publish(last)
		if first {
			// Initial sync failed; let Subscribe return the error and exit.
			return
		}
		slog.Warn("consul registry sync failed, keeping cached snapshot", "scope", g.scope, "error", err)
		jitter := time.Duration(rand.Int64N(int64(backoff/2 + 1)))
		if !sleepContext(g.ctx, backoff+jitter) {
			return
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

func (g *watchGroup) syncOnce(ctx context.Context, waitIndex uint64, initial bool) ([]registry.Instance, uint64, error) {
	ns := g.b.effectiveNamespace(g.scope.Namespace)
	if g.scope.Name != "" {
		return g.syncSingleService(ctx, ns, g.scope.Name, waitIndex, initial)
	}
	return g.syncNamespace(ctx, ns, waitIndex, initial)
}

func (g *watchGroup) syncSingleService(ctx context.Context, ns, serviceName string, waitIndex uint64, initial bool) ([]registry.Instance, uint64, error) {
	reqCtx := ctx
	var cancel context.CancelFunc
	q := &consulapi.QueryOptions{Namespace: ns}
	if !initial && waitIndex > 0 {
		q.WaitIndex = waitIndex
		q.WaitTime = g.b.cfg.waitTime
		// Consul servers add up to WaitTime/16 jitter to blocking queries.
		reqCtx, cancel = context.WithTimeout(ctx, g.b.cfg.waitTime+g.b.cfg.waitTime/16+g.b.cfg.timeout)
	} else {
		reqCtx, cancel = context.WithTimeout(ctx, g.b.cfg.timeout)
	}
	defer cancel()
	q = q.WithContext(reqCtx)

	entries, meta, err := g.b.client.Health().Service(serviceName, g.b.cfg.tag, false, q)
	if err != nil {
		return nil, waitIndex, fmt.Errorf("query consul service %q: %w", serviceName, err)
	}
	nextIndex := waitIndex
	if meta != nil {
		nextIndex = meta.LastIndex
	}
	instances := make([]registry.Instance, 0, len(entries))
	for _, entry := range entries {
		if inst, ok := convertEntry(g.scope, serviceName, entry, g.b.cfg.passingOnly); ok {
			instances = append(instances, inst)
		}
	}
	sortInstances(instances)
	return instances, nextIndex, nil
}

func (g *watchGroup) syncNamespace(ctx context.Context, ns string, waitIndex uint64, initial bool) ([]registry.Instance, uint64, error) {
	serviceNames := g.b.cfg.services
	nextIndex := waitIndex
	if len(serviceNames) == 0 {
		pollWait := min(g.b.cfg.waitTime, g.b.cfg.refreshInterval)
		if pollWait <= 0 {
			pollWait = 5 * time.Second
		}
		q := &consulapi.QueryOptions{Namespace: ns}
		var reqCtx context.Context
		var cancel context.CancelFunc
		if !initial && waitIndex > 0 {
			q.WaitIndex = waitIndex
			q.WaitTime = pollWait
			reqCtx, cancel = context.WithTimeout(ctx, pollWait+pollWait/16+g.b.cfg.timeout)
		} else {
			reqCtx, cancel = context.WithTimeout(ctx, g.b.cfg.timeout)
		}
		q = q.WithContext(reqCtx)
		catalog, meta, err := g.b.client.Catalog().Services(q)
		cancel()
		if err != nil {
			return nil, waitIndex, fmt.Errorf("list consul services: %w", err)
		}
		if meta != nil {
			nextIndex = meta.LastIndex
		}
		serviceNames = make([]string, 0, len(catalog))
		for name, tags := range catalog {
			if name == "consul" || !validSegment(name) {
				continue
			}
			if g.b.cfg.tag != "" && !slices.Contains(tags, g.b.cfg.tag) {
				continue
			}
			serviceNames = append(serviceNames, name)
		}
	}

	const maxHealthConcurrency = 8
	var (
		mu       sync.Mutex
		firstErr error
		all      = make([]registry.Instance, 0, len(serviceNames))
		wg       sync.WaitGroup
		sem      = make(chan struct{}, maxHealthConcurrency)
	)

loop:
	for _, name := range serviceNames {
		if !validSegment(name) {
			continue
		}
		select {
		case <-ctx.Done():
			break loop
		case sem <- struct{}{}:
		}
		if ctx.Err() != nil {
			<-sem
			break loop
		}
		wg.Add(1)
		go func(svcName string) {
			defer wg.Done()
			defer func() { <-sem }()
			reqCtx, cancel := context.WithTimeout(ctx, g.b.cfg.timeout)
			q := (&consulapi.QueryOptions{Namespace: ns}).WithContext(reqCtx)
			entries, _, err := g.b.client.Health().Service(svcName, g.b.cfg.tag, false, q)
			cancel()
			if err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = fmt.Errorf("query consul service %q: %w", svcName, err)
				}
				mu.Unlock()
				return
			}
			local := make([]registry.Instance, 0, len(entries))
			for _, entry := range entries {
				if inst, ok := convertEntry(g.scope, svcName, entry, g.b.cfg.passingOnly); ok {
					local = append(local, inst)
				}
			}
			mu.Lock()
			all = append(all, local...)
			mu.Unlock()
		}(name)
	}
	wg.Wait()
	if firstErr != nil {
		return nil, waitIndex, firstErr
	}
	if err := ctx.Err(); err != nil {
		return nil, waitIndex, err
	}
	sortInstances(all)
	return all, nextIndex, nil
}

func convertEntry(scope registry.Scope, serviceName string, entry *consulapi.ServiceEntry, passingOnly bool) (registry.Instance, bool) {
	if entry == nil || entry.Service == nil {
		return registry.Instance{}, false
	}
	host := strings.TrimSpace(entry.Service.Address)
	if host == "" && entry.Node != nil {
		host = strings.TrimSpace(entry.Node.Address)
	}
	port := entry.Service.Port
	if host == "" || port <= 0 || port > 65535 {
		return registry.Instance{}, false
	}

	status := registry.StatusUp
	agg := entry.Checks.AggregatedStatus()
	if passingOnly {
		if agg != consulapi.HealthPassing {
			status = registry.StatusDown
		}
	} else if agg == consulapi.HealthCritical || agg == consulapi.HealthMaint {
		status = registry.StatusDown
	}
	switch entry.Service.Meta["status"] {
	case registry.StatusDraining:
		status = registry.StatusDraining
	case registry.StatusDown:
		status = registry.StatusDown
	}

	weight := 1
	if entry.Service.Weights.Passing > 0 {
		weight = entry.Service.Weights.Passing
	}
	if wStr := firstNonEmpty(entry.Service.Meta["weight"], entry.Service.Meta["rpc_weight"]); wStr != "" {
		if w, err := strconv.Atoi(wStr); err == nil && w > 0 {
			weight = w
		}
	}

	id := entry.Service.ID
	if id == "" {
		id = fmt.Sprintf("%s-%s-%d", serviceName, host, port)
	}

	var regAt time.Time
	if ts := entry.Service.Meta["registered_at"]; ts != "" {
		regAt, _ = time.Parse(time.RFC3339Nano, ts)
	} else if unixStr := entry.Service.Meta["rpc_register_time"]; unixStr != "" {
		if sec, err := strconv.ParseInt(unixStr, 10, 64); err == nil && sec > 0 {
			regAt = time.Unix(sec, 0).UTC()
		}
	}

	meta := maps.Clone(entry.Service.Meta)
	var props map[string]string
	if scope.Protocol == registry.GRPC {
		props = maps.Clone(entry.Service.Meta)
	}

	instScope := scope
	instScope.Name = serviceName
	if entry.Service.Namespace != "" && instScope.Namespace == "" {
		instScope.Namespace = entry.Service.Namespace
	}

	return registry.Instance{
		Scope:        instScope,
		ID:           id,
		Address:      net.JoinHostPort(strings.Trim(host, "[]"), strconv.Itoa(port)),
		HTTPHost:     host,
		Version:      firstNonEmpty(entry.Service.Meta["version"], entry.Service.Meta["rpc_version"]),
		Status:       status,
		Weight:       weight,
		RegisteredAt: regAt,
		Env:          firstNonEmpty(entry.Service.Meta["env"], entry.Service.Meta["rpc_env"]),
		Tags:         slices.Clone(entry.Service.Tags),
		Metadata:     meta,
		Properties:   props,
	}, true
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

func sortInstances(values []registry.Instance) {
	slices.SortFunc(values, func(a, b registry.Instance) int {
		if n := cmp.Compare(a.Name, b.Name); n != 0 {
			return n
		}
		return cmp.Compare(a.ID, b.ID)
	})
}

func snapshotsEqual(a, b registry.Snapshot) bool {
	if (a.Err == nil) != (b.Err == nil) {
		return false
	}
	if a.Err != nil && b.Err != nil && a.Err.Error() != b.Err.Error() {
		return false
	}
	if (a.Instances == nil) != (b.Instances == nil) || len(a.Instances) != len(b.Instances) {
		return false
	}
	for i := range a.Instances {
		x, y := a.Instances[i], b.Instances[i]
		if x.Scope != y.Scope || x.ID != y.ID || x.Address != y.Address || x.HTTPHost != y.HTTPHost ||
			x.Version != y.Version || x.Status != y.Status || x.Weight != y.Weight || x.Env != y.Env ||
			!x.RegisteredAt.Equal(y.RegisteredAt) || !slices.Equal(x.Tags, y.Tags) ||
			!maps.Equal(x.Metadata, y.Metadata) || !maps.Equal(x.Properties, y.Properties) {
			return false
		}
	}
	return true
}
