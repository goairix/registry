// Package consul registers and discovers HTTP and gRPC endpoints on a Consul cluster.
package consul

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/goairix/registry"
	consulapi "github.com/hashicorp/consul/api"
)

// Config configures the Consul registry backend.
type Config struct {
	Address         string        // Consul HTTP API address; defaults to "127.0.0.1:8500".
	Scheme          string        // "http" or "https"; inferred from TLS when empty.
	Token           string        // Consul ACL token.
	Datacenter      string        // Consul datacenter.
	Namespace       string        // Default Consul Enterprise namespace.
	Tag             string        // Optional Consul service tag filter and registration tag.
	PassingOnly     *bool         // When true (default), non-passing checks map to StatusDown.
	Services        []string      // Optional static service whitelist for namespace-wide Subscribe.
	TTL             time.Duration // Registration TTL check duration; defaults to 15s.
	Timeout         time.Duration // Per-request timeout; defaults to 5s.
	WaitTime        time.Duration // Blocking query wait duration; defaults to 30s.
	RefreshInterval time.Duration // Polling/resync interval; defaults to 5s.
	TLS             *tls.Config   // Optional TLS configuration (cloned internally).
}

var (
	_ registry.Registrar = (*Backend)(nil)
	_ registry.Discovery = (*Backend)(nil)
	_ registry.Pinger    = (*Backend)(nil)
)

type normalizedConfig struct {
	namespace       string
	tag             string
	passingOnly     bool
	services        []string
	ttl             time.Duration
	timeout         time.Duration
	waitTime        time.Duration
	refreshInterval time.Duration
}

func normalizeConfig(cfg Config) normalizedConfig {
	ttl := cfg.TTL
	if ttl <= 0 {
		ttl = 15 * time.Second
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	waitTime := cfg.WaitTime
	if waitTime <= 0 {
		waitTime = 30 * time.Second
	}
	refreshInterval := cfg.RefreshInterval
	if refreshInterval <= 0 {
		refreshInterval = 5 * time.Second
	}
	passingOnly := true
	if cfg.PassingOnly != nil {
		passingOnly = *cfg.PassingOnly
	}
	var services []string
	for _, s := range cfg.Services {
		if trimmed := strings.TrimSpace(s); trimmed != "" && validSegment(trimmed) {
			services = append(services, trimmed)
		}
	}
	return normalizedConfig{
		namespace:       strings.TrimSpace(cfg.Namespace),
		tag:             strings.TrimSpace(cfg.Tag),
		passingOnly:     passingOnly,
		services:        services,
		ttl:             ttl,
		timeout:         timeout,
		waitTime:        waitTime,
		refreshInterval: refreshInterval,
	}
}

// Backend implements registry.Registrar, registry.Discovery, and registry.Pinger on Consul.
type Backend struct {
	client    *consulapi.Client
	transport *http.Transport
	cfg       normalizedConfig

	ctx           context.Context
	cancel        context.CancelFunc
	mu            sync.Mutex
	registerMu    sync.Mutex
	registrations map[regKey]*registration
	groups        map[registry.Scope]*watchGroup
	wg            sync.WaitGroup
	closeOnce     sync.Once
	closeDone     chan struct{}
	closeErr      error
}

type regKey struct {
	namespace string
	name      string
	id        string
}

// New creates a Consul backend with an owned HTTP transport and bounded client timeout.
func New(cfg Config) (*Backend, error) {
	nc := normalizeConfig(cfg)
	address := strings.TrimSpace(cfg.Address)
	if address == "" {
		address = "127.0.0.1:8500"
	}
	scheme := strings.TrimSpace(cfg.Scheme)
	if scheme == "" {
		if cfg.TLS != nil {
			scheme = "https"
		} else {
			scheme = "http"
		}
	}

	apiCfg := consulapi.DefaultConfig()
	apiCfg.Address = address
	apiCfg.Scheme = scheme
	apiCfg.Token = cfg.Token
	apiCfg.Datacenter = cfg.Datacenter
	apiCfg.Namespace = nc.namespace
	apiCfg.WaitTime = nc.waitTime

	var ownedTransport *http.Transport
	if base, ok := http.DefaultTransport.(*http.Transport); ok {
		ownedTransport = base.Clone()
	} else {
		ownedTransport = &http.Transport{}
	}
	if cfg.TLS != nil {
		ownedTransport.TLSClientConfig = cfg.TLS.Clone()
	}
	apiCfg.Transport = ownedTransport
	apiCfg.HttpClient = &http.Client{
		Transport: ownedTransport,
		Timeout:   max(nc.waitTime+nc.timeout, 15*time.Second),
	}

	client, err := consulapi.NewClient(apiCfg)
	if err != nil {
		ownedTransport.CloseIdleConnections()
		return nil, fmt.Errorf("init consul client: %w", err)
	}
	b := newBackend(client, ownedTransport, nc)
	return b, nil
}

// NewWithClient creates a Consul backend using a caller-owned *consulapi.Client.
// Close and Shutdown revoke registrations and stop watches without closing caller transports.
func NewWithClient(client *consulapi.Client, cfg Config) (*Backend, error) {
	if client == nil {
		return nil, errors.New("consul client must not be nil")
	}
	return newBackend(client, nil, normalizeConfig(cfg)), nil
}

func newBackend(client *consulapi.Client, transport *http.Transport, nc normalizedConfig) *Backend {
	ctx, cancel := context.WithCancel(context.Background())
	return &Backend{
		client:        client,
		transport:     transport,
		cfg:           nc,
		ctx:           ctx,
		cancel:        cancel,
		registrations: make(map[regKey]*registration),
		groups:        make(map[registry.Scope]*watchGroup),
		closeDone:     make(chan struct{}),
	}
}

func (b *Backend) effectiveNamespace(scopeNS string) string {
	if ns := strings.TrimSpace(scopeNS); ns != "" {
		return ns
	}
	return b.cfg.namespace
}

// Ping checks connectivity to Consul Catalog API under the backend timeout.
func (b *Backend) Ping(ctx context.Context) error {
	return b.PingScope(ctx, registry.Scope{Protocol: registry.HTTP})
}

// PingScope checks connectivity for the scope's Consul namespace.
func (b *Backend) PingScope(ctx context.Context, scope registry.Scope) error {
	if ctx == nil {
		ctx = context.Background()
	}
	pingCtx, cancel := context.WithTimeout(ctx, b.cfg.timeout)
	defer cancel()
	q := (&consulapi.QueryOptions{
		Namespace: b.effectiveNamespace(scope.Namespace),
	}).WithContext(pingCtx)
	_, _, err := b.client.Catalog().Services(q)
	return err
}

// Close stops all watches and renewals, revokes registrations, and releases idle connections.
func (b *Backend) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), b.cfg.timeout)
	defer cancel()
	return b.Shutdown(ctx)
}

// Shutdown stops the backend and bounds registration cleanup by ctx.
func (b *Backend) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	b.closeOnce.Do(func() {
		b.mu.Lock()
		b.cancel()
		owners := make([]*registration, 0, len(b.registrations))
		for _, r := range b.registrations {
			owners = append(owners, r)
		}
		b.mu.Unlock()

		go func() {
			defer close(b.closeDone)
			errs := make([]error, len(owners))
			var wg sync.WaitGroup
			for i, r := range owners {
				wg.Go(func() { errs[i] = r.Revoke(ctx) })
			}
			wg.Wait()
			b.wg.Wait()
			if b.transport != nil {
				b.transport.CloseIdleConnections()
			}
			b.closeErr = errors.Join(errs...)
		}()
	})
	select {
	case <-b.closeDone:
		return b.closeErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
