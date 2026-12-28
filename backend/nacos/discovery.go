package nacos

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"math/rand/v2"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/goairix/registry"
	"github.com/nacos-group/nacos-sdk-go/v2/model"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"
)

type watchGroup struct {
	b      *Backend
	scope  registry.Scope
	group  string
	ctx    context.Context
	cancel context.CancelFunc

	// Protected by b.mu:
	subs       map[*subscription]struct{}
	snapshot   *registry.Snapshot
	initialErr error
	ready      chan struct{}

	// initialReady gates push-callback publication until the first snapshot is published atomically.
	initialReady atomic.Bool

	// Protected by stateMu:
	stateMu      sync.Mutex
	unsubscribed bool
	services     map[string][]registry.Instance
	subscribed   map[string]*vo.SubscribeParam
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

// Subscribe resolves a single service or all services in the Nacos group and streams real-time snapshots.
func (b *Backend) Subscribe(ctx context.Context, scope registry.Scope) (registry.Subscription, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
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
		wCtx, wCancel := context.WithCancel(b.ctx)
		g = &watchGroup{
			b:          b,
			scope:      scope,
			group:      b.effectiveGroup(scope.Namespace),
			ctx:        wCtx,
			cancel:     wCancel,
			subs:       make(map[*subscription]struct{}),
			ready:      make(chan struct{}),
			services:   make(map[string][]registry.Instance),
			subscribed: make(map[string]*vo.SubscribeParam),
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

func (g *watchGroup) run() {
	defer func() {
		b := g.b
		b.mu.Lock()
		for s := range g.subs {
			close(s.updates)
			delete(g.subs, s)
		}
		if b.groups[g.scope] == g {
			delete(b.groups, g.scope)
		}
		b.mu.Unlock()
		_ = g.unsubscribeAll()
	}()

	if err := g.syncServices(g.ctx); err != nil {
		if g.ctx.Err() != nil {
			g.publishInitial(registry.Snapshot{Err: g.ctx.Err()})
			return
		}
		g.publishInitial(registry.Snapshot{Err: err})
		return
	}

	// Publish initial snapshot built AFTER Subscribe registrations, so any push that raced
	// during syncServices is already folded into g.services and cannot be lost.
	g.publishInitial(g.buildSnapshot(nil))
	g.initialReady.Store(true)
	// Publish only if a push modified g.services between buildSnapshot and initialReady=true.
	g.publish(g.buildSnapshot(nil))

	if g.scope.Name != "" {
		<-g.ctx.Done()
		return
	}

	backoff := time.Second
	const maxBackoff = 30 * time.Second
	for {
		if !sleepContext(g.ctx, g.b.cfg.refreshInterval) {
			return
		}
		if err := g.syncServices(g.ctx); err != nil {
			if g.ctx.Err() != nil {
				return
			}
			slog.Warn("nacos registry directory refresh failed, keeping cached snapshot", "scope", g.scope, "error", err)
			g.publish(g.buildSnapshot(err))
			jitter := time.Duration(rand.Int64N(int64(backoff/2 + 1)))
			if !sleepContext(g.ctx, backoff+jitter) {
				return
			}
			backoff = min(backoff*2, maxBackoff)
			continue
		}
		backoff = time.Second
		g.publish(g.buildSnapshot(nil))
	}
}

func (g *watchGroup) publishInitial(initial registry.Snapshot) {
	g.b.mu.Lock()
	defer g.b.mu.Unlock()
	if g.snapshot != nil {
		return
	}
	g.snapshot = &initial
	g.initialErr = initial.Err
	for s := range g.subs {
		s.initial = initial.Clone()
	}
	close(g.ready)
}

func (g *watchGroup) publish(next registry.Snapshot) {
	g.b.mu.Lock()
	defer g.b.mu.Unlock()
	if g.ctx.Err() != nil {
		return
	}
	if g.snapshot == nil {
		return
	}
	if snapshotsEqual(*g.snapshot, next) {
		return
	}
	g.snapshot = &next
	for s := range g.subs {
		select {
		case <-s.updates:
		default:
		}
		s.updates <- next.Clone()
	}
}

func (g *watchGroup) syncServices(ctx context.Context) error {
	names, err := g.listServices(ctx)
	if err != nil {
		return err
	}
	active := make(map[string]struct{}, len(names))
	for _, name := range names {
		active[name] = struct{}{}
	}

	// Unsubscribe removed services.
	g.stateMu.Lock()
	var toUnsub []*vo.SubscribeParam
	for name, param := range g.subscribed {
		if _, ok := active[name]; !ok {
			toUnsub = append(toUnsub, param)
			delete(g.subscribed, name)
			delete(g.services, name)
		}
	}
	g.stateMu.Unlock()
	for _, param := range toUnsub {
		_ = g.b.client.Unsubscribe(param)
	}

	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return err
		}
		raw, err := g.b.client.SelectAllInstances(vo.SelectAllInstancesParam{
			ServiceName: name,
			GroupName:   g.group,
			Clusters:    g.b.cfg.clusters,
		})
		if err != nil {
			return fmt.Errorf("select nacos instances for %q: %w", name, err)
		}
		converted := convertInstances(g.scope, name, raw)
		g.stateMu.Lock()
		if g.unsubscribed {
			g.stateMu.Unlock()
			return context.Canceled
		}
		g.services[name] = converted
		g.stateMu.Unlock()

		if err := g.ensureSubscribed(name); err != nil {
			return fmt.Errorf("subscribe nacos service %q: %w", name, err)
		}
	}
	return nil
}

func (g *watchGroup) listServices(ctx context.Context) ([]string, error) {
	if g.scope.Name != "" {
		return []string{g.scope.Name}, nil
	}
	if len(g.b.cfg.services) > 0 {
		return g.b.cfg.services, nil
	}
	const (
		pageSize = 100
		maxPages = 1000
	)
	var all []string
	seen := make(map[string]struct{})
	for page := uint32(1); page <= maxPages; page++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		res, err := g.b.client.GetAllServicesInfo(vo.GetAllServiceInfoParam{
			GroupName: g.group,
			PageNo:    page,
			PageSize:  pageSize,
		})
		if err != nil {
			return nil, err
		}
		if len(res.Doms) == 0 {
			break
		}
		for _, dom := range res.Doms {
			if !validSegment(dom) {
				continue
			}
			if _, dup := seen[dom]; dup {
				continue
			}
			seen[dom] = struct{}{}
			all = append(all, dom)
		}
		if len(res.Doms) < pageSize || int64(len(all)) >= res.Count {
			break
		}
	}
	return all, nil
}

func (g *watchGroup) ensureSubscribed(serviceName string) error {
	g.stateMu.Lock()
	if g.unsubscribed || g.ctx.Err() != nil {
		g.stateMu.Unlock()
		return context.Canceled
	}
	if _, exists := g.subscribed[serviceName]; exists {
		g.stateMu.Unlock()
		return nil
	}
	param := &vo.SubscribeParam{
		ServiceName: serviceName,
		GroupName:   g.group,
		Clusters:    g.b.cfg.clusters,
		SubscribeCallback: func(services []model.Instance, cbErr error) {
			if g.ctx.Err() != nil {
				return
			}
			if cbErr != nil {
				if g.initialReady.Load() {
					g.publish(g.buildSnapshot(cbErr))
				}
				return
			}
			converted := convertInstances(g.scope, serviceName, services)
			g.stateMu.Lock()
			if g.unsubscribed {
				g.stateMu.Unlock()
				return
			}
			if _, stillTracked := g.subscribed[serviceName]; !stillTracked {
				g.stateMu.Unlock()
				return
			}
			g.services[serviceName] = converted
			g.stateMu.Unlock()
			if g.initialReady.Load() {
				g.publish(g.buildSnapshot(nil))
			}
		},
	}
	g.subscribed[serviceName] = param
	g.stateMu.Unlock()

	if err := g.b.client.Subscribe(param); err != nil {
		g.stateMu.Lock()
		if g.subscribed[serviceName] == param {
			delete(g.subscribed, serviceName)
		}
		g.stateMu.Unlock()
		// nacos-sdk-go registers the callback in serviceInfoHolder before performing the RPC
		// and does not remove it on error; unsubscribe explicitly to prevent permanent leaks.
		_ = g.b.client.Unsubscribe(param)
		return err
	}

	// Re-check cancellation after Subscribe returns so a concurrent unsubscribeAll cannot leak param.
	g.stateMu.Lock()
	leaked := g.unsubscribed || g.ctx.Err() != nil
	if leaked && g.subscribed[serviceName] == param {
		delete(g.subscribed, serviceName)
	}
	g.stateMu.Unlock()
	if leaked {
		_ = g.b.client.Unsubscribe(param)
		return context.Canceled
	}
	return nil
}

func (g *watchGroup) unsubscribeAll() error {
	g.stateMu.Lock()
	g.unsubscribed = true
	params := make([]*vo.SubscribeParam, 0, len(g.subscribed))
	for name, p := range g.subscribed {
		params = append(params, p)
		delete(g.subscribed, name)
	}
	g.stateMu.Unlock()

	var errs []error
	for _, p := range params {
		if err := g.b.client.Unsubscribe(p); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (g *watchGroup) buildSnapshot(err error) registry.Snapshot {
	g.stateMu.Lock()
	values := make([]registry.Instance, 0)
	for _, list := range g.services {
		values = append(values, list...)
	}
	g.stateMu.Unlock()
	slices.SortFunc(values, func(a, b registry.Instance) int {
		if n := cmp.Compare(a.Name, b.Name); n != 0 {
			return n
		}
		return cmp.Compare(a.ID, b.ID)
	})
	return registry.Snapshot{Instances: values, Err: err}
}

func convertInstances(scope registry.Scope, serviceName string, raw []model.Instance) []registry.Instance {
	result := make([]registry.Instance, 0, len(raw))
	for _, item := range raw {
		if item.Ip == "" || item.Port == 0 || item.Port > 65535 {
			continue
		}
		meta := maps.Clone(item.Metadata)
		status := registry.StatusDown
		if item.Healthy && item.Enable {
			status = registry.StatusUp
		}
		switch meta["status"] {
		case registry.StatusDraining:
			status = registry.StatusDraining
		case registry.StatusDown:
			status = registry.StatusDown
		}
		weight := int(math.Round(item.Weight))
		if weight <= 0 {
			if wStr := firstNonEmpty(meta["weight"], meta["rpc_weight"]); wStr != "" {
				if w, err := strconv.Atoi(wStr); err == nil && w > 0 {
					weight = w
				}
			}
		}
		if weight <= 0 {
			weight = 1
		}
		id := meta["instance_id"]
		if id == "" {
			id = item.InstanceId
		}
		if id == "" {
			id = fmt.Sprintf("%s-%s-%d", serviceName, item.Ip, item.Port)
		}
		var regAt time.Time
		if ts := meta["registered_at"]; ts != "" {
			regAt, _ = time.Parse(time.RFC3339Nano, ts)
		} else if unixStr := meta["rpc_register_time"]; unixStr != "" {
			if sec, err := strconv.ParseInt(unixStr, 10, 64); err == nil && sec > 0 {
				regAt = time.Unix(sec, 0).UTC()
			}
		}
		var props map[string]string
		if scope.Protocol == registry.GRPC {
			props = maps.Clone(meta)
		}
		instScope := scope
		instScope.Name = serviceName
		cleanHost := strings.Trim(item.Ip, "[]")
		result = append(result, registry.Instance{
			Scope:        instScope,
			ID:           id,
			Address:      net.JoinHostPort(cleanHost, strconv.FormatUint(item.Port, 10)),
			HTTPHost:     item.Ip,
			Version:      firstNonEmpty(meta["version"], meta["rpc_version"]),
			Status:       status,
			Weight:       weight,
			RegisteredAt: regAt,
			Env:          firstNonEmpty(meta["env"], meta["rpc_env"]),
			Metadata:     meta,
			Properties:   props,
		})
	}
	return result
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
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
