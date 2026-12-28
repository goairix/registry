// Package nacos registers and discovers HTTP and gRPC endpoints on a Nacos v2/v3 cluster.
package nacos

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/goairix/registry"
	"github.com/nacos-group/nacos-sdk-go/v2/clients"
	"github.com/nacos-group/nacos-sdk-go/v2/clients/naming_client"
	"github.com/nacos-group/nacos-sdk-go/v2/common/constant"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"
)

// Config configures the Nacos registry backend (compatible with Nacos v2 and v3 gRPC protocol).
type Config struct {
	Addresses       []string      // e.g. ["127.0.0.1:8848"] or ["https://nacos.internal:8848"].
	NamespaceID     string        // Nacos namespace ID.
	GroupName       string        // Default Nacos group name; defaults to "DEFAULT_GROUP".
	ClusterName     string        // Registration cluster name; defaults to "DEFAULT".
	Clusters        []string      // Optional discovery cluster filter.
	Services        []string      // Optional static service whitelist for group-wide Subscribe.
	Username        string        // Nacos username.
	Password        string        // Nacos password.
	AccessKey       string        // Aliyun ACM/MSE AccessKey.
	SecretKey       string        // Aliyun ACM/MSE SecretKey.
	Timeout         time.Duration // RPC timeout; defaults to 5s.
	RefreshInterval time.Duration // Service directory refresh interval for group-wide Subscribe; defaults to 10s.
	LogLevel        string        // Nacos SDK log level; defaults to "warn".
	LogDir          string        // Optional Nacos SDK log dir; defaults to a private temp dir cleaned on Close.
	CacheDir        string        // Optional Nacos SDK cache dir; defaults to a private temp dir cleaned on Close.
}

var (
	_ registry.Registrar = (*Backend)(nil)
	_ registry.Discovery = (*Backend)(nil)
	_ registry.Pinger    = (*Backend)(nil)
)

type normalizedConfig struct {
	groupName       string
	clusterName     string
	clusters        []string
	services        []string
	timeout         time.Duration
	refreshInterval time.Duration
}

func normalizeConfig(cfg Config) normalizedConfig {
	groupName := strings.TrimSpace(cfg.GroupName)
	if groupName == "" {
		groupName = constant.DEFAULT_GROUP
	}
	clusterName := strings.TrimSpace(cfg.ClusterName)
	if clusterName == "" {
		clusterName = "DEFAULT"
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	refreshInterval := cfg.RefreshInterval
	if refreshInterval <= 0 {
		refreshInterval = 10 * time.Second
	}
	var services []string
	for _, s := range cfg.Services {
		if trimmed := strings.TrimSpace(s); trimmed != "" {
			services = append(services, trimmed)
		}
	}
	return normalizedConfig{
		groupName:       groupName,
		clusterName:     clusterName,
		clusters:        slices.Clone(cfg.Clusters),
		services:        services,
		timeout:         timeout,
		refreshInterval: refreshInterval,
	}
}

type regKey struct {
	group string
	name  string
	id    string
}

// Backend implements registry.Registrar, registry.Discovery, and registry.Pinger on Nacos.
type Backend struct {
	client       naming_client.INamingClient
	ownsClient   bool
	ownedTempDir string
	cfg          normalizedConfig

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

// New creates a Nacos backend with an owned naming client and private temp dirs if unspecified.
func New(cfg Config) (*Backend, error) {
	serverConfigs, err := parseServerConfigs(cfg.Addresses)
	if err != nil {
		return nil, err
	}
	nc := normalizeConfig(cfg)
	logLevel := strings.TrimSpace(cfg.LogLevel)
	if logLevel == "" {
		logLevel = "warn"
	}

	var ownedTempDir string
	logDir := cfg.LogDir
	cacheDir := cfg.CacheDir
	if logDir == "" || cacheDir == "" {
		tmp, err := os.MkdirTemp("", "registry-nacos-*")
		if err != nil {
			return nil, fmt.Errorf("create private nacos temp dir: %w", err)
		}
		ownedTempDir = tmp
		if logDir == "" {
			logDir = filepath.Join(tmp, "log")
		}
		if cacheDir == "" {
			cacheDir = filepath.Join(tmp, "cache")
		}
	}

	clientCfg := constant.NewClientConfig(
		constant.WithNamespaceId(cfg.NamespaceID),
		constant.WithTimeoutMs(uint64(nc.timeout.Milliseconds())),
		constant.WithNotLoadCacheAtStart(true),
		constant.WithUsername(cfg.Username),
		constant.WithPassword(cfg.Password),
		constant.WithAccessKey(cfg.AccessKey),
		constant.WithSecretKey(cfg.SecretKey),
		constant.WithLogLevel(logLevel),
		constant.WithLogDir(logDir),
		constant.WithCacheDir(cacheDir),
	)
	client, err := clients.NewNamingClient(vo.NacosClientParam{
		ClientConfig:  clientCfg,
		ServerConfigs: serverConfigs,
	})
	if err != nil {
		if ownedTempDir != "" {
			_ = os.RemoveAll(ownedTempDir)
		}
		return nil, fmt.Errorf("init nacos naming client: %w", err)
	}
	return newBackend(client, true, ownedTempDir, nc), nil
}

// NewWithClient creates a Nacos backend using a caller-owned naming_client.INamingClient.
// Close and Shutdown unsubscribe and deregister without closing client.
func NewWithClient(client naming_client.INamingClient, cfg Config) (*Backend, error) {
	if client == nil {
		return nil, errors.New("nacos client must not be nil")
	}
	return newBackend(client, false, "", normalizeConfig(cfg)), nil
}

func newBackend(client naming_client.INamingClient, ownsClient bool, ownedTempDir string, nc normalizedConfig) *Backend {
	ctx, cancel := context.WithCancel(context.Background())
	return &Backend{
		client:        client,
		ownsClient:    ownsClient,
		ownedTempDir:  ownedTempDir,
		cfg:           nc,
		ctx:           ctx,
		cancel:        cancel,
		registrations: make(map[regKey]*registration),
		groups:        make(map[registry.Scope]*watchGroup),
		closeDone:     make(chan struct{}),
	}
}

func parseServerConfigs(addresses []string) ([]constant.ServerConfig, error) {
	configs := make([]constant.ServerConfig, 0, len(addresses))
	for idx, raw := range addresses {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		scheme := "http"
		hostPort := raw
		if strings.HasPrefix(hostPort, "https://") {
			scheme = "https"
			hostPort = strings.TrimPrefix(hostPort, "https://")
		} else if strings.HasPrefix(hostPort, "http://") {
			scheme = "http"
			hostPort = strings.TrimPrefix(hostPort, "http://")
		}
		hostPort = strings.TrimRight(hostPort, "/")
		if strings.Contains(hostPort, "@") {
			return nil, fmt.Errorf("invalid nacos address at index %d: embedded credentials are not allowed", idx)
		}
		host, portStr, err := net.SplitHostPort(hostPort)
		if err != nil {
			return nil, fmt.Errorf("invalid nacos address at index %d: %w", idx, err)
		}
		port, err := strconv.ParseUint(portStr, 10, 64)
		if err != nil || port == 0 || port > 65535 {
			return nil, fmt.Errorf("invalid nacos port at index %d", idx)
		}
		configs = append(configs, *constant.NewServerConfig(host, port, constant.WithScheme(scheme)))
	}
	if len(configs) == 0 {
		return nil, errors.New("nacos addresses must not be empty")
	}
	return configs, nil
}

func (b *Backend) effectiveGroup(scopeNS string) string {
	if g := strings.TrimSpace(scopeNS); g != "" {
		return g
	}
	return b.cfg.groupName
}

// Ping verifies Nacos service listing reachability for the default group.
func (b *Backend) Ping(ctx context.Context) error {
	return b.PingScope(ctx, registry.Scope{Protocol: registry.HTTP})
}

// PingScope verifies Nacos reachability for the scope's group.
func (b *Backend) PingScope(ctx context.Context, scope registry.Scope) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := b.client.GetAllServicesInfo(vo.GetAllServiceInfoParam{
		GroupName: b.effectiveGroup(scope.Namespace),
		PageNo:    1,
		PageSize:  1,
	})
	return err
}

// Close stops watches, revokes registrations, unsubscribes callbacks, and closes owned resources.
func (b *Backend) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), b.cfg.timeout)
	defer cancel()
	return b.Shutdown(ctx)
}

// Shutdown stops the backend and bounds cleanup by ctx without blocking on in-flight RPCs.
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
		for _, g := range b.groups {
			for s := range g.subs {
				close(s.updates)
				delete(g.subs, s)
			}
			g.cancel()
		}
		b.groups = make(map[registry.Scope]*watchGroup)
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
			if b.ownsClient {
				b.client.CloseClient()
			}
			if b.ownedTempDir != "" {
				_ = os.RemoveAll(b.ownedTempDir)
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
