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
	"sync"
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
	subs     map[*subscription]struct{}
	snapshot *registry.Snapshot

	// Protected by stateMu:
	stateMu    sync.Mutex
	services   map[string][]registry.Instance
	subscribed map[string]*vo.SubscribeParam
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
	// Keep strict lock order: watchMu -> mu.
	b.watchMu.Lock()
	b.mu.Lock()
	if _, ok := g.subs[s]; !ok {
		b.mu.Unlock()
		b.watchMu.Unlock()
		return
	}
	close(s.updates)
	delete(g.subs, s)
	lastSub := len(g.subs) == 0
	if lastSub && b.groups[g.scope] == g {
		delete(b.groups, g.scope)
	}
	b.mu.Unlock()

	if lastSub {
		g.cancel()
		_ = g.unsubscribeAll()
	}
	b.watchMu.Unlock()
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

	// Fast path: join an already-initialized watchGroup under b.mu.
	b.mu.Lock()
	if err := b.ctx.Err(); err != nil {
		b.mu.Unlock()
		return nil, fmt.Errorf("%w: %w", registry.ErrClosed, err)
	}
	if g := b.groups[scope]; g != nil && g.snapshot != nil {
		s := &subscription{
			group:   g,
			initial: g.snapshot.Clone(),
			updates: make(chan registry.Snapshot, 1),
		}
		g.subs[s] = struct{}{}
		b.mu.Unlock()
		return s, nil
	}
	b.mu.Unlock()

	// Slow path: serialize cold-start initial sync + Subscribe under watchMu.
	b.watchMu.Lock()
	defer b.watchMu.Unlock()

	b.mu.Lock()
	if err := b.ctx.Err(); err != nil {
		b.mu.Unlock()
		return nil, fmt.Errorf("%w: %w", registry.ErrClosed, err)
	}
	if g := b.groups[scope]; g != nil && g.snapshot != nil {
		s := &subscription{
			group:   g,
			initial: g.snapshot.Clone(),
			updates: make(chan registry.Snapshot, 1),
		}
		g.subs[s] = struct{}{}
		b.mu.Unlock()
		return s, nil
	}
	b.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	wCtx, wCancel := context.WithCancel(b.ctx)
	g := &watchGroup{
		b:          b,
		scope:      scope,
		group:      b.effectiveGroup(scope.Namespace),
		ctx:        wCtx,
		cancel:     wCancel,
		subs:       make(map[*subscription]struct{}),
		services:   make(map[string][]registry.Instance),
		subscribed: make(map[string]*vo.SubscribeParam),
	}

	if err := g.syncServices(ctx); err != nil {
		wCancel()
		_ = g.unsubscribeAll()
		return nil, err
	}

	initial := g.buildSnapshot(nil)
	s := &subscription{
		group:   g,
		initial: initial.Clone(),
		updates: make(chan registry.Snapshot, 1),
	}

	b.mu.Lock()
	if err := b.ctx.Err(); err != nil {
		b.mu.Unlock()
		wCancel()
		_ = g.unsubscribeAll()
		return nil, fmt.Errorf("%w: %w", registry.ErrClosed, err)
	}
	g.snapshot = &initial
	g.subs[s] = struct{}{}
	b.groups[scope] = g
	if scope.Name == "" {
		b.wg.Go(g.refreshLoop)
	}
	b.mu.Unlock()

	return s, nil
}

func (g *watchGroup) refreshLoop() {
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
		if err := g.ctx.Err(); err != nil {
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
	const pageSize = 100
	var all []string
	for page := uint32(1); ; page++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := g.ctx.Err(); err != nil {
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
		all = append(all, res.Doms...)
		if len(res.Doms) < pageSize || int64(len(all)) >= res.Count {
			break
		}
	}
	return all, nil
}

func (g *watchGroup) ensureSubscribed(serviceName string) error {
	g.stateMu.Lock()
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
				g.publish(g.buildSnapshot(cbErr))
				return
			}
			converted := convertInstances(g.scope, serviceName, services)
			g.stateMu.Lock()
			if _, stillTracked := g.subscribed[serviceName]; !stillTracked {
				g.stateMu.Unlock()
				return
			}
			g.services[serviceName] = converted
			g.stateMu.Unlock()
			g.publish(g.buildSnapshot(nil))
		},
	}
	g.subscribed[serviceName] = param
	g.stateMu.Unlock()

	if err := g.b.client.Subscribe(param); err != nil {
		g.stateMu.Lock()
		delete(g.subscribed, serviceName)
		g.stateMu.Unlock()
		return err
	}
	return nil
}

func (g *watchGroup) unsubscribeAll() error {
	g.stateMu.Lock()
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

func (g *watchGroup) publish(next registry.Snapshot) {
	g.b.mu.Lock()
	defer g.b.mu.Unlock()
	if g.ctx.Err() != nil {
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
		if meta["status"] == registry.StatusDraining {
			status = registry.StatusDraining
		}
		weight := int(math.Round(item.Weight))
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
		}
		var props map[string]string
		if scope.Protocol == registry.GRPC {
			props = maps.Clone(meta)
		}
		instScope := scope
		instScope.Name = serviceName
		result = append(result, registry.Instance{
			Scope:        instScope,
			ID:           id,
			Address:      net.JoinHostPort(item.Ip, strconv.FormatUint(item.Port, 10)),
			HTTPHost:     item.Ip,
			Version:      meta["version"],
			Status:       status,
			Weight:       weight,
			RegisteredAt: regAt,
			Env:          meta["env"],
			Metadata:     meta,
			Properties:   props,
		})
	}
	return result
}
