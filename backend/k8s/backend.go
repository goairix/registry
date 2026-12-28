// Package k8s discovers HTTP and gRPC endpoints from Kubernetes EndpointSlices.
//
// In Kubernetes, Pod registration and health transitions are managed natively by kubelet
// readiness probes and the EndpointSlice controller; therefore Backend implements
// registry.Discovery (and registry.Pinger) only and intentionally omits registry.Registrar.
package k8s

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/goairix/registry"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sdiscovery "k8s.io/client-go/discovery"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
)

const (
	annotationWeight        = "registry.goairix.io/weight"
	annotationVersion       = "registry.goairix.io/version"
	legacyAnnotationWeight  = "gateway.goairix.io/weight"
	legacyAnnotationVersion = "gateway.goairix.io/version"
	rpcAnnotationWeight     = "rpc.goairix.io/weight"
	rpcAnnotationVersion    = "rpc.goairix.io/version"
)

// Config configures the Kubernetes EndpointSlice discovery backend.
type Config struct {
	Kubeconfig    string        // Path to kubeconfig; empty uses rest.InClusterConfig().
	Namespace     string        // Kubernetes namespace to watch; empty watches all namespaces.
	PortName      string        // Optional EndpointSlice port name filter (e.g. "http" or "grpc").
	LabelSelector string        // Optional EndpointSlice label selector.
	ResyncPeriod  time.Duration // Informer resync period; defaults to 5m.
	Timeout       time.Duration // Initial cache sync timeout; defaults to 10s.
}

var (
	_ registry.Discovery = (*Backend)(nil)
	_ registry.Pinger    = (*Backend)(nil)
)

type subscription struct {
	b       *Backend
	scope   registry.Scope
	initial registry.Snapshot
	last    []registry.Instance
	updates chan registry.Snapshot
}

func (s *subscription) Initial() registry.Snapshot        { return s.initial.Clone() }
func (s *subscription) Updates() <-chan registry.Snapshot { return s.updates }
func (s *subscription) Close() {
	b := s.b
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.subs[s]; !ok {
		return
	}
	close(s.updates)
	delete(b.subs, s)
}

// index holds an immutable rebuild snapshot for fast, lock-friendly per-scope filtering.
type index struct {
	all         []registry.Instance
	byNS        map[string][]registry.Instance
	byFQN       map[fqnKey][]registry.Instance
	byBare      map[string][]registry.Instance // Only populated when a service name appears in exactly one namespace.
	bareAmbName map[string]struct{}
}

type fqnKey struct {
	namespace string
	name      string
}

// Backend implements read-only registry.Discovery and registry.Pinger over Kubernetes EndpointSlices.
type Backend struct {
	client    kubernetes.Interface
	namespace string
	portName  string
	informer  cache.SharedIndexInformer

	mu          sync.RWMutex
	closed      bool
	idx         *index
	subs        map[*subscription]struct{}
	synced      atomic.Bool
	stopCh      chan struct{}
	done        chan struct{}
	rebuildCh   chan struct{}
	rebuildDone chan struct{}
	closeOnce   sync.Once
}

// New creates a Kubernetes EndpointSlice discovery backend and waits for initial cache sync.
func New(cfg Config) (*Backend, error) {
	var (
		restCfg *rest.Config
		err     error
	)
	if kc := strings.TrimSpace(cfg.Kubeconfig); kc != "" {
		restCfg, err = clientcmd.BuildConfigFromFlags("", kc)
	} else {
		restCfg, err = rest.InClusterConfig()
	}
	if err != nil {
		return nil, fmt.Errorf("load kubernetes config: %w", err)
	}
	client, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		return nil, fmt.Errorf("create kubernetes client: %w", err)
	}
	return NewWithClient(client, cfg)
}

// NewWithClient creates a Kubernetes EndpointSlice discovery backend using a caller-provided client.
func NewWithClient(client kubernetes.Interface, cfg Config) (*Backend, error) {
	if client == nil {
		return nil, errors.New("kubernetes client must not be nil")
	}
	resync := cfg.ResyncPeriod
	if resync <= 0 {
		resync = 5 * time.Minute
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	ns := strings.TrimSpace(cfg.Namespace)
	portName := strings.TrimSpace(cfg.PortName)
	labelSelector := strings.TrimSpace(cfg.LabelSelector)

	var infOpts []informers.SharedInformerOption
	if ns != "" {
		infOpts = append(infOpts, informers.WithNamespace(ns))
	}
	if labelSelector != "" {
		infOpts = append(infOpts, informers.WithTweakListOptions(func(lo *metav1.ListOptions) {
			lo.LabelSelector = labelSelector
		}))
	}

	factory := informers.NewSharedInformerFactoryWithOptions(client, resync, infOpts...)
	informer := factory.Discovery().V1().EndpointSlices().Informer()

	b := &Backend{
		client:      client,
		namespace:   ns,
		portName:    portName,
		informer:    informer,
		idx:         &index{},
		subs:        make(map[*subscription]struct{}),
		stopCh:      make(chan struct{}),
		done:        make(chan struct{}),
		rebuildCh:   make(chan struct{}, 1),
		rebuildDone: make(chan struct{}),
	}

	signalRebuild := func() {
		if !b.synced.Load() {
			return
		}
		select {
		case b.rebuildCh <- struct{}{}:
		default:
		}
	}

	_, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(any) { signalRebuild() },
		UpdateFunc: func(oldObj, newObj any) {
			// Skip no-op Resync updates to avoid O(N) cluster rebuilds on every resync tick.
			if oldSlice, ok1 := oldObj.(*discoveryv1.EndpointSlice); ok1 {
				if newSlice, ok2 := newObj.(*discoveryv1.EndpointSlice); ok2 &&
					oldSlice != nil && newSlice != nil &&
					oldSlice.ResourceVersion != "" && oldSlice.ResourceVersion == newSlice.ResourceVersion {
					return
				}
			}
			signalRebuild()
		},
		DeleteFunc: func(any) { signalRebuild() },
	})
	if err != nil {
		return nil, fmt.Errorf("register EndpointSlice event handler: %w", err)
	}

	go func() {
		defer close(b.done)
		informer.Run(b.stopCh)
	}()

	syncCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if !cache.WaitForCacheSync(syncCtx.Done(), informer.HasSynced) {
		close(b.rebuildDone)
		_ = b.Close()
		return nil, errors.New("timed out waiting for kubernetes EndpointSlice cache sync")
	}
	// Perform the initial synchronous rebuild BEFORE launching the rebuild worker to eliminate startup races.
	b.rebuild()
	b.synced.Store(true)

	go func() {
		defer close(b.rebuildDone)
		for {
			select {
			case <-b.stopCh:
				return
			case <-b.rebuildCh:
				b.rebuild()
			}
		}
	}()
	// Trigger one coalesced rebuild in case an event arrived between initial rebuild and synced=true.
	signalRebuild()
	return b, nil
}

// Subscribe returns a live subscription for the requested scope.
//
// Scope matching rules:
//   - Scope.Name == "": all services in Scope.Namespace (or all watched namespaces when empty).
//   - Scope.Name == "svc.ns": explicit service "svc" in namespace "ns".
//   - Scope.Name == "svc": service "svc" in Scope.Namespace (or Config.Namespace); when both are empty
//     (cluster-wide), matches only if "svc" exists in a single unique namespace to prevent cross-tenant hijacking.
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

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, registry.ErrClosed
	}

	initial := b.snapshotForScopeLocked(scope)
	s := &subscription{
		b:       b,
		scope:   scope,
		initial: initial,
		last:    initial.Instances,
		updates: make(chan registry.Snapshot, 1),
	}
	b.subs[s] = struct{}{}
	return s, nil
}

func (b *Backend) rebuild() {
	objs := b.informer.GetStore().List()

	all := make([]registry.Instance, 0, len(objs))
	byNS := make(map[string][]registry.Instance)
	byFQN := make(map[fqnKey][]registry.Instance)
	bareNamespaces := make(map[string]map[string]struct{})
	bareInstances := make(map[string][]registry.Instance)

	for _, obj := range objs {
		slice, ok := obj.(*discoveryv1.EndpointSlice)
		if !ok || slice == nil {
			continue
		}
		serviceName := slice.Labels[discoveryv1.LabelServiceName]
		if serviceName == "" {
			continue
		}
		// Record namespace ownership BEFORE port filtering so scaling a conflicting service
		// to 0 endpoints (empty Ports) cannot bypass cross-namespace bare-name ambiguity protection.
		if bareNamespaces[serviceName] == nil {
			bareNamespaces[serviceName] = make(map[string]struct{})
		}
		bareNamespaces[serviceName][slice.Namespace] = struct{}{}

		port := resolvePort(slice.Ports, b.portName)
		if port <= 0 {
			continue
		}
		weight := parseAnnotationInt(slice.Annotations, 1, annotationWeight, legacyAnnotationWeight, rpcAnnotationWeight)
		version := parseAnnotationString(slice.Annotations, annotationVersion, legacyAnnotationVersion, rpcAnnotationVersion)

		var instances []registry.Instance
		for _, ep := range slice.Endpoints {
			status := endpointStatus(ep.Conditions)
			zone := ""
			if ep.Zone != nil {
				zone = *ep.Zone
			}
			for _, addr := range ep.Addresses {
				if addr == "" {
					continue
				}
				id := fmt.Sprintf("%s/%s:%d", slice.Namespace, addr, port)
				if ep.TargetRef != nil && ep.TargetRef.Name != "" {
					id = fmt.Sprintf("%s/%s/%s:%d", slice.Namespace, ep.TargetRef.Name, addr, port)
				}
				meta := map[string]string{
					"namespace": slice.Namespace,
				}
				if zone != "" {
					meta["zone"] = zone
				}
				if version != "" {
					meta["version"] = version
				}
				instances = append(instances, registry.Instance{
					Scope: registry.Scope{
						Namespace: slice.Namespace,
						Name:      serviceName,
					},
					ID:       id,
					Address:  net.JoinHostPort(strings.Trim(addr, "[]"), strconv.Itoa(port)),
					HTTPHost: addr,
					Weight:   weight,
					Version:  version,
					Status:   status,
					Metadata: meta,
				})
			}
		}

		all = append(all, instances...)
		byNS[slice.Namespace] = append(byNS[slice.Namespace], instances...)
		key := fqnKey{namespace: slice.Namespace, name: serviceName}
		byFQN[key] = append(byFQN[key], instances...)
		bareInstances[serviceName] = append(bareInstances[serviceName], instances...)
	}

	sortInstances(all)
	for k := range byNS {
		sortInstances(byNS[k])
	}
	for k := range byFQN {
		sortInstances(byFQN[k])
	}

	byBare := make(map[string][]registry.Instance)
	amb := make(map[string]struct{})
	for svc, nsSet := range bareNamespaces {
		if len(nsSet) == 1 {
			sortInstances(bareInstances[svc])
			byBare[svc] = bareInstances[svc]
		} else {
			amb[svc] = struct{}{}
		}
	}

	nextIdx := &index{
		all:         all,
		byNS:        byNS,
		byFQN:       byFQN,
		byBare:      byBare,
		bareAmbName: amb,
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	b.idx = nextIdx
	for s := range b.subs {
		matched := b.matchedForScopeLocked(s.scope)
		if instancesMatchScope(s.last, matched, s.scope.Protocol) {
			continue
		}
		snap := cloneForScope(matched, s.scope.Protocol)
		s.last = snap.Instances
		select {
		case <-s.updates:
		default:
		}
		s.updates <- snap
	}
}

// IsBareNameAmbiguous reports whether serviceName currently exists across multiple Kubernetes
// namespaces (including namespaces whose EndpointSlices have zero endpoints or empty ports).
// Callers in cluster-wide mode can use this to block bare-name aliasing and prevent cross-tenant hijacking.
func (b *Backend) IsBareNameAmbiguous(serviceName string) bool {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.idx == nil {
		return false
	}
	_, amb := b.idx.bareAmbName[serviceName]
	return amb
}

func (b *Backend) matchedForScopeLocked(scope registry.Scope) []registry.Instance {
	targetNS := strings.TrimSpace(scope.Namespace)
	if targetNS == "" {
		targetNS = b.namespace
	}

	switch {
	case scope.Name == "":
		if targetNS != "" {
			return b.idx.byNS[targetNS]
		}
		return b.idx.all
	case strings.Contains(scope.Name, "."):
		svc, ns, ok := strings.Cut(scope.Name, ".")
		if ok && svc != "" && ns != "" && (targetNS == "" || targetNS == ns) {
			return b.idx.byFQN[fqnKey{namespace: ns, name: svc}]
		}
		return nil
	case targetNS != "":
		return b.idx.byFQN[fqnKey{namespace: targetNS, name: scope.Name}]
	default:
		return b.idx.byBare[scope.Name]
	}
}

func (b *Backend) snapshotForScopeLocked(scope registry.Scope) registry.Snapshot {
	return cloneForScope(b.matchedForScopeLocked(scope), scope.Protocol)
}

func cloneForScope(matched []registry.Instance, proto registry.Protocol) registry.Snapshot {
	out := make([]registry.Instance, len(matched))
	for i, inst := range matched {
		cp := inst.Clone()
		cp.Protocol = proto
		if proto == registry.GRPC {
			cp.Properties = maps.Clone(cp.Metadata)
		}
		out[i] = cp
	}
	return registry.Snapshot{Instances: out}
}

func instancesMatchScope(prev, raw []registry.Instance, proto registry.Protocol) bool {
	if len(prev) != len(raw) {
		return false
	}
	for i := range prev {
		a, b := prev[i], raw[i]
		if a.Namespace != b.Namespace ||
			a.Name != b.Name ||
			a.Protocol != proto ||
			a.ID != b.ID ||
			a.Address != b.Address ||
			a.HTTPHost != b.HTTPHost ||
			a.Version != b.Version ||
			a.Status != b.Status ||
			a.Weight != b.Weight ||
			a.Env != b.Env ||
			!a.RegisteredAt.Equal(b.RegisteredAt) ||
			!slices.Equal(a.Tags, b.Tags) ||
			!maps.Equal(a.Metadata, b.Metadata) {
			return false
		}
	}
	return true
}

func resolvePort(ports []discoveryv1.EndpointPort, portName string) int {
	for _, p := range ports {
		if p.Port == nil || *p.Port <= 0 || *p.Port > 65535 {
			continue
		}
		if portName != "" {
			if p.Name != nil && *p.Name == portName {
				return int(*p.Port)
			}
			continue
		}
		return int(*p.Port)
	}
	return 0
}

func endpointStatus(cond discoveryv1.EndpointConditions) string {
	ready := cond.Ready == nil || *cond.Ready
	terminating := cond.Terminating != nil && *cond.Terminating
	serving := cond.Serving != nil && *cond.Serving
	if ready && !terminating {
		return registry.StatusUp
	}
	if terminating && serving {
		return registry.StatusDraining
	}
	return registry.StatusDown
}

func parseAnnotationInt(ann map[string]string, fallback int, keys ...string) int {
	if ann == nil {
		return fallback
	}
	for _, key := range keys {
		if raw := strings.TrimSpace(ann[key]); raw != "" {
			if v, err := strconv.Atoi(raw); err == nil && v > 0 {
				return v
			}
		}
	}
	return fallback
}

func parseAnnotationString(ann map[string]string, keys ...string) string {
	if ann == nil {
		return ""
	}
	for _, key := range keys {
		if v := strings.TrimSpace(ann[key]); v != "" {
			return v
		}
	}
	return ""
}

func sortInstances(values []registry.Instance) {
	slices.SortFunc(values, func(a, b registry.Instance) int {
		if n := cmp.Compare(a.Namespace, b.Namespace); n != 0 {
			return n
		}
		if n := cmp.Compare(a.Name, b.Name); n != 0 {
			return n
		}
		return cmp.Compare(a.ID, b.ID)
	})
}

// Ping checks Kubernetes API server reachability within a bounded 3s timeout.
func (b *Backend) Ping(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	pingCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	_, err := k8sdiscovery.ToServerVersionInterfaceWithContext(b.client.Discovery()).ServerVersionWithContext(pingCtx)
	return err
}

// Close stops the Informer, waits for the rebuild worker to exit, and closes active subscriptions.
func (b *Backend) Close() error {
	return b.Shutdown(context.Background())
}

// Shutdown stops the Informer and waits for cleanup within ctx.
func (b *Backend) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	b.closeOnce.Do(func() {
		b.mu.Lock()
		b.closed = true
		for s := range b.subs {
			close(s.updates)
			delete(b.subs, s)
		}
		b.mu.Unlock()
		close(b.stopCh)
	})

	done := make(chan struct{})
	go func() {
		<-b.done
		<-b.rebuildDone
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
