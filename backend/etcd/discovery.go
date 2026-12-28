package etcd

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/goairix/registry"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// A group owns one worker per active scope. Backend.mu protects subscriptions and snapshot.
type watchGroup struct {
	b          *Backend
	scope      registry.Scope
	dir        string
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

func discoveryDir(scope registry.Scope) (string, error) {
	dir, err := prefix(scope)
	if err != nil {
		return "", err
	}
	if scope.Name != "" {
		if !validSegment(scope.Name) {
			return "", fmt.Errorf("invalid discovery name %q", scope.Name)
		}
		dir += scope.Name + "/"
	}
	return dir, nil
}

func (b *Backend) Subscribe(ctx context.Context, scope registry.Scope) (registry.Subscription, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	dir, err := discoveryDir(scope)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", registry.ErrInvalidScope, err)
	}
	b.mu.Lock()
	if err = b.ctx.Err(); err != nil {
		b.mu.Unlock()
		return nil, fmt.Errorf("%w: %w", registry.ErrClosed, err)
	}
	g := b.groups[scope]
	if g == nil {
		worker, cancel := context.WithCancel(b.ctx)
		g = &watchGroup{b: b, scope: scope, dir: dir, ctx: worker, cancel: cancel, subs: make(map[*subscription]struct{}), ready: make(chan struct{})}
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
	err = errors.Join(ctx.Err(), g.initialErr)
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

func (g *watchGroup) apply(rows map[string]registry.Instance, key string, data []byte, deleted bool) {
	delete(rows, key)
	if deleted {
		return
	}
	i, err := decode(g.scope, key, data)
	if err != nil {
		slog.Warn("ignoring invalid registry record", "key", key, "error", err)
		return
	}
	rows[key] = i
}

func snapshot(rows map[string]registry.Instance) registry.Snapshot {
	values := make([]registry.Instance, 0, len(rows))
	for _, v := range rows {
		values = append(values, v)
	}
	slices.SortFunc(values, func(a, b registry.Instance) int {
		if n := cmp.Compare(a.Name, b.Name); n != 0 {
			return n
		}
		return cmp.Compare(a.ID, b.ID)
	})
	return registry.Snapshot{Instances: values}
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
	var last registry.Snapshot
	backoff := 250 * time.Millisecond
	const maxBackoff = 10 * time.Second
	for g.ctx.Err() == nil {
		op, cancel := context.WithTimeout(g.ctx, g.b.timeout)
		resp, err := g.b.client.Get(op, g.dir, clientv3.WithPrefix())
		cancel()
		if g.ctx.Err() != nil {
			return
		}
		if err == nil {
			backoff = 250 * time.Millisecond
			rows := make(map[string]registry.Instance, len(resp.Kvs))
			for _, kv := range resp.Kvs {
				g.apply(rows, string(kv.Key), kv.Value, false)
			}
			last = snapshot(rows)
			g.publish(last)
			err = g.watch(rows, &last, resp.Header.Revision+1)
		}
		if g.ctx.Err() != nil {
			return
		}
		last.Err = err
		g.publish(last)
		if last.Instances == nil {
			return
		}
		jitter := time.Duration(rand.Int64N(int64(backoff/4 + 1)))
		timer := time.NewTimer(backoff + jitter)
		select {
		case <-g.ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

func (g *watchGroup) watch(rows map[string]registry.Instance, last *registry.Snapshot, rev int64) error {
	ctx, cancel := context.WithCancel(g.ctx)
	defer cancel()
	stream, stopWatch := g.b.openWatch(clientv3.WithRequireLeader(ctx), g.b.timeout, g.dir, clientv3.WithPrefix(), clientv3.WithRev(rev))
	defer stopWatch()
	// The etcd client silently reconnects a broken stream. Probe a key inside the
	// permitted prefix so consumers can distinguish a quiet service from an outage.
	probe := time.NewTicker(max(time.Second, g.b.timeout))
	defer probe.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-probe.C:
			if err := g.b.pingDir(ctx, g.dir); err != nil {
				return err
			}
		case response, ok := <-stream:
			if !ok {
				return errors.New("etcd watch closed")
			}
			if err := response.Err(); err != nil {
				return err
			}
			if len(response.Events) == 0 {
				continue
			}
			for _, ev := range response.Events {
				g.apply(rows, string(ev.Kv.Key), ev.Kv.Value, ev.Type == clientv3.EventTypeDelete)
			}
			*last = snapshot(rows)
			g.publish(*last)
		}
	}
}
