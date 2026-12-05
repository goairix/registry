// Package etcd registers and discovers HTTP and gRPC endpoints on an etcd v3 cluster.
package etcd

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/goairix/registry"
	clientv3 "go.etcd.io/etcd/client/v3"
)

type Backend struct {
	client        *clientv3.Client
	ttl           int64
	timeout       time.Duration
	ctx           context.Context
	cancel        context.CancelFunc
	mu            sync.Mutex
	registrations map[*registration]struct{}
	groups        map[registry.Scope]*watchGroup
	wg            sync.WaitGroup
	closeOnce     sync.Once
	closeDone     chan struct{}
	closeErr      error
}

// New creates a backend. The first operation contacts etcd using the configured credentials.
func New(cfg clientv3.Config, ttl time.Duration) (*Backend, error) {
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = 5 * time.Second
	}
	if ttl <= 0 {
		ttl = 10 * time.Second
	}
	c, err := clientv3.New(cfg)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(c.Ctx())
	return &Backend{client: c, ttl: max(1, int64(ttl/time.Second)), timeout: cfg.DialTimeout, ctx: ctx, cancel: cancel, closeDone: make(chan struct{}), registrations: make(map[*registration]struct{}), groups: make(map[registry.Scope]*watchGroup)}, nil
}

// Ping performs a linearizable etcd read for the legacy gateway health check.
func (b *Backend) Ping(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, b.timeout)
	defer cancel()
	_, err := b.client.Get(ctx, "ping")
	return err
}

// ClusterID identifies the actual cluster behind a set of endpoints.
func (b *Backend) ClusterID(ctx context.Context) (uint64, error) {
	op, cancel := context.WithTimeout(ctx, b.timeout)
	defer cancel()
	members, err := b.client.MemberList(op)
	if err != nil {
		return 0, err
	}
	return members.Header.ClusterId, nil
}

// Close stops all watches and renewals, then revokes outstanding leases under a shared deadline.
func (b *Backend) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), b.timeout)
	defer cancel()
	return b.Shutdown(ctx)
}

// Shutdown stops the backend and bounds lease cleanup by the supplied context.
func (b *Backend) Shutdown(ctx context.Context) error {
	b.closeOnce.Do(func() {
		b.mu.Lock()
		b.cancel()
		owners := make([]*registration, 0, len(b.registrations))
		for owner := range b.registrations {
			owners = append(owners, owner)
		}
		b.mu.Unlock()
		go func() {
			defer close(b.closeDone)
			errs := make([]error, len(owners))
			var wg sync.WaitGroup
			for n, r := range owners {
				wg.Go(func() { errs[n] = r.Revoke(ctx) })
			}
			wg.Wait()
			b.wg.Wait()
			b.closeErr = errors.Join(append(errs, b.client.Close())...)
		}()
	})
	select {
	case <-b.closeDone:
		return b.closeErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Watch can block before it returns a channel. Bound that handshake without shortening a healthy stream.
func (b *Backend) openWatch(ctx context.Context, timeout time.Duration, key string, opts ...clientv3.OpOption) (clientv3.WatchChan, context.CancelFunc) {
	ctx, cancel := context.WithCancel(ctx)
	timer := time.AfterFunc(timeout, cancel)
	stream := b.client.Watch(ctx, key, opts...)
	timer.Stop()
	return stream, cancel
}
