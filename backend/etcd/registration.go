package etcd

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/goairix/registry"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
)

var errOwnerLost = registry.ErrOwnerLost

type updateRequest struct {
	ctx      context.Context
	instance registry.Instance
	reply    chan error
}

// Only the registration loop mutates the desired instance, revision and lease.
// After done closes, Revoke may safely read the final lease ID.
type registration struct {
	b           *Backend
	key         string
	opts        registry.RegisterOptions
	ctx         context.Context
	stop        context.CancelFunc
	done        chan struct{}
	updates     chan updateRequest
	changes     chan registry.Instance
	instance    registry.Instance
	data        string
	lease       clientv3.LeaseID
	revision    int64
	watch       clientv3.WatchChan
	cancelWatch context.CancelFunc
	healthy     bool
}

// Register publishes one lease-backed endpoint. When an OnChange callback is busy,
// subsequent observations coalesce to the latest state until the callback returns.
func (b *Backend) Register(ctx context.Context, i registry.Instance, opts ...registry.RegisterOption) (registry.Registration, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	dir, err := prefix(i.Scope)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", registry.ErrInvalidScope, err)
	}
	i = i.Clone()
	if i.RegisteredAt.IsZero() {
		i.RegisteredAt = time.Now().UTC().Truncate(time.Second)
	}
	if i.Status == "" {
		i.Status = registry.StatusUp
	}
	data, err := encode(i)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", registry.ErrInvalidInstance, err)
	}
	r := &registration{b: b, key: dir + i.Name + "/" + i.ID, instance: i, data: string(data), updates: make(chan updateRequest), done: make(chan struct{}), healthy: true}
	for _, o := range opts {
		if o != nil {
			o(&r.opts)
		}
	}
	if r.opts.HealthInterval <= 0 {
		r.opts.HealthInterval = 5 * time.Second
	}
	r.ctx, r.stop = context.WithCancel(b.ctx)
	b.mu.Lock()
	if err := b.ctx.Err(); err != nil {
		b.mu.Unlock()
		r.stop()
		return nil, fmt.Errorf("%w: %w", registry.ErrClosed, err)
	}
	b.registrations[r] = struct{}{}
	b.wg.Add(1)
	b.mu.Unlock()

	op, cancel := r.opContext(ctx)
	err = r.publish(op, r.data)
	if err == nil {
		err = op.Err()
	}
	cancel()
	if err != nil {
		r.Stop()
		close(r.done)
		b.wg.Done()
		cleanup, release := context.WithTimeout(context.Background(), b.timeout)
		defer release()
		revokeErr := r.Revoke(cleanup)
		// No handle reaches the caller. Renewal has stopped, so TTL bounds
		// the lifetime of a lease even when remote cleanup fails.
		if revokeErr != nil {
			b.mu.Lock()
			delete(b.registrations, r)
			b.mu.Unlock()
		}
		return nil, errors.Join(err, revokeErr)
	}
	if r.opts.OnChange != nil {
		r.changes = make(chan registry.Instance, 1)
		go r.dispatch()
	}
	go r.run()
	return r, nil
}

func (r *registration) opContext(parent context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(parent, r.b.timeout)
	unlink := context.AfterFunc(r.ctx, cancel)
	if r.ctx.Err() != nil {
		cancel()
	}
	return ctx, func() { unlink(); cancel() }
}

func (r *registration) Update(ctx context.Context, i registry.Instance) error {
	if ctx == nil {
		ctx = context.Background()
	}
	req := updateRequest{ctx: ctx, instance: i.Clone(), reply: make(chan error, 1)}
	select {
	case <-r.ctx.Done():
		return fmt.Errorf("%w: %w", registry.ErrClosed, r.ctx.Err())
	case <-ctx.Done():
		return ctx.Err()
	case r.updates <- req:
	}
	select {
	case <-r.ctx.Done():
		return fmt.Errorf("%w: %w", registry.ErrClosed, r.ctx.Err())
	case <-ctx.Done():
		return ctx.Err()
	case err := <-req.reply:
		return err
	}
}

func (r *registration) update(req updateRequest) error {
	i := req.instance
	if i.Scope != r.instance.Scope || i.ID != r.instance.ID {
		return fmt.Errorf("%w: registration identity cannot change", registry.ErrInvalidInstance)
	}
	if i.RegisteredAt.IsZero() {
		i.RegisteredAt = r.instance.RegisteredAt
	}
	if i.Status == "" {
		i.Status = registry.StatusUp
	}
	data, err := encode(i)
	if err != nil {
		return fmt.Errorf("%w: %w", registry.ErrInvalidInstance, err)
	}
	if string(data) == r.data {
		return nil
	}
	op, cancel := r.opContext(req.ctx)
	defer cancel()
	if err := op.Err(); err != nil {
		return err
	}
	if r.healthy {
		if err := r.publish(op, string(data)); err != nil {
			return err
		}
	}
	r.data, r.instance = string(data), i
	return nil
}

func (r *registration) Stop() { r.stop() }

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
	r.b.mu.Lock()
	_, pending := r.b.registrations[r]
	r.b.mu.Unlock()
	if !pending {
		return nil
	}
	if r.lease != 0 {
		_, err := r.b.client.Revoke(ctx, r.lease)
		if err != nil && !errors.Is(err, rpctypes.ErrLeaseNotFound) {
			return err
		}
	}
	r.b.mu.Lock()
	delete(r.b.registrations, r)
	r.b.mu.Unlock()
	return nil
}

// A lease is saved before the write so even an ambiguous commit can be cleaned up.
// Compare against ownership on every update and only acquire an unoccupied key.
func (r *registration) publish(ctx context.Context, data string) error {
	fresh := r.lease == 0
	if fresh {
		res, err := r.b.client.Grant(ctx, r.b.ttl)
		if err != nil {
			return err
		}
		r.lease = res.ID
	}
	put := clientv3.OpPut(r.key, data, clientv3.WithLease(r.lease))
	guard := clientv3.Compare(clientv3.CreateRevision(r.key), "=", 0)
	if !fresh {
		guard = clientv3.Compare(clientv3.LeaseValue(r.key), "=", int64(r.lease))
	}
	res, err := r.b.client.Txn(ctx).If(guard).Then(put).Else(clientv3.OpGet(r.key)).Commit()
	if err != nil {
		return err
	}
	if !res.Succeeded {
		if fresh || len(res.Responses[0].GetResponseRange().Kvs) > 0 {
			return errOwnerLost
		}
		res, err = r.b.client.Txn(ctx).If(clientv3.Compare(clientv3.CreateRevision(r.key), "=", 0)).Then(put).Commit()
		if err != nil {
			return err
		}
		if !res.Succeeded {
			return errOwnerLost
		}
	}
	r.revision = res.Header.Revision
	return nil
}

func (r *registration) dispatch() {
	for {
		select {
		case <-r.ctx.Done():
			return
		case i := <-r.changes:
			if r.ctx.Err() != nil {
				return
			}
			r.opts.OnChange(i)
		}
	}
}

func (r *registration) observe(kv *mvccpb.KeyValue) error {
	if kv.Lease != int64(r.lease) {
		return errOwnerLost
	}
	if kv.ModRevision <= r.revision {
		return nil
	}
	i, err := decode(r.instance.Scope, r.key, kv.Value)
	if err != nil {
		slog.Warn("invalid registration update", "key", r.key, "error", err)
		return nil
	}
	i.Address, i.RegisteredAt = r.instance.Address, r.instance.RegisteredAt
	data, err := encode(i)
	if err != nil {
		return err
	}
	changed := string(data) != r.data
	r.instance, r.data, r.revision = i, string(data), kv.ModRevision
	if changed && r.changes != nil {
		// A slow observer receives the latest state once it returns. Renewal and
		// health withdrawals must never wait for application callback code.
		select {
		case <-r.changes:
		default:
		}
		r.changes <- i.Clone()
	}
	return nil
}

func (r *registration) resetWatch() {
	if r.cancelWatch != nil {
		r.cancelWatch()
		r.cancelWatch = nil
	}
	r.watch = nil
}

func (r *registration) startWatch() {
	r.watch, r.cancelWatch = r.b.openWatch(r.ctx, min(r.b.timeout, time.Duration(r.b.ttl)*time.Second/3), r.key, clientv3.WithRev(r.revision+1))
}

// reconcile establishes ownership and a fresh watch after lease loss or compaction.
func (r *registration) reconcile(ctx context.Context) error {
	if r.lease == 0 {
		if err := r.publish(ctx, r.data); err != nil {
			return err
		}
	}
	res, err := r.b.client.Get(ctx, r.key)
	if err != nil {
		return err
	}
	if len(res.Kvs) == 0 {
		if err := r.publish(ctx, r.data); err != nil {
			return err
		}
	} else {
		if err := r.observe(res.Kvs[0]); err != nil {
			return err
		}
		r.revision = res.Header.Revision
	}
	r.startWatch()
	return nil
}

func (r *registration) maintain(ctx context.Context) error {
	if !r.healthy {
		if r.lease == 0 {
			return nil
		}
		_, err := r.b.client.Revoke(ctx, r.lease)
		if err != nil && !errors.Is(err, rpctypes.ErrLeaseNotFound) {
			return err
		}
		r.lease = 0
		return nil
	}
	if r.lease != 0 {
		if _, err := r.b.client.KeepAliveOnce(ctx, r.lease); err != nil {
			if !errors.Is(err, rpctypes.ErrLeaseNotFound) {
				return err
			}
			r.resetWatch()
			r.lease = 0
		}
	}
	if r.watch == nil {
		return r.reconcile(ctx)
	}
	return nil
}

// Run the caller's probe outside the lease loop. A probe may shut its own registry down.
func (r *registration) probeHealth(changes chan<- bool) {
	tick := time.NewTicker(r.opts.HealthInterval)
	defer tick.Stop()
	healthy := true
	for {
		select {
		case <-r.ctx.Done():
			return
		case <-tick.C:
			probe, cancel := context.WithTimeout(r.ctx, r.opts.HealthInterval)
			ok := r.opts.HealthCheck(probe) == nil
			cancel()
			if healthy == ok {
				continue
			}
			healthy = ok
			select {
			case changes <- ok:
			case <-r.ctx.Done():
				return
			}
		}
	}
}

func (r *registration) run() {
	defer r.b.wg.Done()
	defer close(r.done)
	defer r.resetWatch()
	defer r.Stop()
	r.startWatch()
	renew := time.NewTicker(time.Duration(r.b.ttl) * time.Second / 3)
	defer renew.Stop()
	var checks chan bool
	if r.opts.HealthCheck != nil {
		checks = make(chan bool)
		go r.probeHealth(checks)
	}
	for r.ctx.Err() == nil {
		var err error
		select {
		case <-r.ctx.Done():
			return
		case req := <-r.updates:
			err = r.update(req)
			req.reply <- err
		case healthy := <-checks:
			r.healthy = healthy
			r.resetWatch()
			op, cancel := r.opContext(r.ctx)
			err = r.maintain(op)
			cancel()
		case <-renew.C:
			op, cancel := r.opContext(r.ctx)
			err = r.maintain(op)
			cancel()
		case res, open := <-r.watch:
			if !open || res.Err() != nil {
				r.resetWatch()
				continue
			}
			for _, ev := range res.Events {
				if ev.Kv.ModRevision <= r.revision {
					continue
				}
				if ev.Type == clientv3.EventTypeDelete {
					r.resetWatch()
					op, cancel := r.opContext(r.ctx)
					err = r.reconcile(op)
					cancel()
					break
				}
				if err = r.observe(ev.Kv); err != nil {
					break
				}
			}
		}
		if errors.Is(err, errOwnerLost) {
			return
		}
		if err != nil && r.ctx.Err() == nil {
			slog.Warn("registry operation failed", "key", r.key, "error", err)
		}
	}
}
