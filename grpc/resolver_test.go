package grpc_test

import (
	"context"
	"errors"
	"net"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goairix/registry"
	adapter "github.com/goairix/registry/grpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	pb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/resolver"
)

type testSource struct {
	scope    chan registry.Scope
	offline  atomic.Bool
	attempts atomic.Uint32
	sub      *stream
}

func (s *testSource) Subscribe(_ context.Context, scope registry.Scope) (registry.Subscription, error) {
	s.attempts.Add(1)
	if s.offline.Load() {
		return nil, errors.New("offline")
	}
	select {
	case s.scope <- scope:
	default:
	}
	return s.sub, nil
}

type stream struct {
	first   registry.Snapshot
	changes chan registry.Snapshot
	closed  chan struct{}
}

func (s *stream) Initial() registry.Snapshot        { return s.first }
func (s *stream) Updates() <-chan registry.Snapshot { return s.changes }
func (s *stream) Close()                            { close(s.closed) }

func TestClientConnRecoversAndWithdraws(t *testing.T) {
	l, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	srv := grpc.NewServer()
	pb.RegisterHealthServer(srv, health.NewServer())
	go func() { _ = srv.Serve(l) }()
	defer srv.Stop()
	start := registry.Snapshot{Instances: []registry.Instance{{Address: l.Addr().String(), Status: "up"}}}
	source := &testSource{scope: make(chan registry.Scope, 1), sub: &stream{first: start, changes: make(chan registry.Snapshot), closed: make(chan struct{})}}
	source.offline.Store(true)
	builder := adapter.NewBuilder(source, "/app/", nil)
	conn, e := grpc.NewClient(builder.Scheme()+":///orders", grpc.WithResolvers(builder), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if e != nil {
		t.Fatal(e)
	}
	defer conn.Close()
	client := pb.NewHealthClient(conn)
	call := func() error {
		ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
		defer cancel()
		_, err := client.Check(ctx, &pb.HealthCheckRequest{})
		return err
	}
	if call() == nil {
		t.Fatal("offline lookup succeeded")
	}
	source.offline.Store(false)
	eventually(t, func() bool { return call() == nil })
	if got := <-source.scope; got != (registry.Scope{Namespace: "/app/", Protocol: registry.GRPC, Name: "orders"}) {
		t.Fatalf("scope: %+v", got)
	}
	source.sub.changes <- registry.Snapshot{Instances: start.Instances, Err: errors.New("watch lost")}
	if e := call(); e != nil {
		t.Fatalf("lost cached endpoint: %v", e)
	}
	source.sub.changes <- registry.Snapshot{Instances: []registry.Instance{{Address: l.Addr().String(), Status: "down"}}}
	eventually(t, func() bool { return call() != nil })
	source.sub.changes <- start
	eventually(t, func() bool { return call() == nil })
	source.sub.changes <- registry.Snapshot{}
	eventually(t, func() bool { return call() != nil })
	if e := conn.Close(); e != nil {
		t.Fatal(e)
	}
	select {
	case <-source.sub.closed:
	case <-time.After(time.Second):
		t.Fatal("subscription still active")
	}
}
func eventually(t *testing.T, condition func() bool) {
	t.Helper()
	end := time.Now().Add(5 * time.Second)
	for !condition() {
		if time.Now().After(end) {
			t.Fatal("condition timed out")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestClosingOfflineConnectionStopsRetries(t *testing.T) {
	source := &testSource{}
	source.offline.Store(true)
	b := adapter.NewBuilder(source, "", nil)
	cc, e := grpc.NewClient(b.Scheme()+":///orders", grpc.WithResolvers(b), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if e != nil {
		t.Fatal(e)
	}
	cc.Connect()
	eventually(t, func() bool { return source.attempts.Load() >= 2 })
	if e := cc.Close(); e != nil {
		t.Fatal(e)
	}
	n := source.attempts.Load()
	time.Sleep(400 * time.Millisecond)
	if source.attempts.Load() != n {
		t.Fatal("new subscription after close")
	}
}

// A new connection may join an existing watch while the store is disconnected.
func TestJoinStaleSubscription(t *testing.T) {
	stale := errors.New("watch offline")
	source := &testSource{sub: &stream{first: registry.Snapshot{Err: stale, Instances: []registry.Instance{{Address: "localhost:4312", Status: "up"}}}, changes: make(chan registry.Snapshot, 1), closed: make(chan struct{})}}
	b := adapter.NewBuilder(source, "", nil)
	states := make(chan resolver.State, 4)
	cc := &recordingConn{states: states, errors: make(chan error, 4)}
	sub, err := b.Build(resolver.Target{URL: url.URL{Path: "/orders"}}, cc, resolver.BuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	select {
	case s := <-states:
		if len(s.Endpoints) != 1 {
			t.Fatal("cached endpoint lost")
		}
	case <-time.After(time.Second):
		t.Fatal("cached initial snapshot was not applied")
	}
	select {
	case e := <-cc.errors:
		if !errors.Is(e, stale) {
			t.Fatal(e)
		}
	case <-time.After(time.Second):
		t.Fatal("missing stale indication")
	}
	// A slow reader can miss the healthy empty update before an outage.
	source.sub.changes <- registry.Snapshot{Instances: []registry.Instance{}, Err: stale}
	select {
	case s := <-states:
		if len(s.Endpoints) != 0 {
			t.Fatal("withdrawn endpoint survived stale snapshot")
		}
	case <-time.After(time.Second):
		t.Fatal("cached empty set was not applied")
	}

}

type recordingConn struct {
	resolver.ClientConn
	states chan resolver.State
	errors chan error
}

func (c *recordingConn) UpdateState(s resolver.State) error { c.states <- s; return nil }
func (c *recordingConn) ReportError(e error)                { c.errors <- e }

func TestResubscribesWhenUpdatesChannelCloses(t *testing.T) {
	first := &stream{
		first:   registry.Snapshot{Instances: []registry.Instance{{Address: "127.0.0.1:5001", Status: registry.StatusUp}}},
		changes: make(chan registry.Snapshot),
		closed:  make(chan struct{}),
	}
	second := &stream{
		first:   registry.Snapshot{Instances: []registry.Instance{{Address: "127.0.0.1:5002", Status: registry.StatusUp}}},
		changes: make(chan registry.Snapshot),
		closed:  make(chan struct{}),
	}
	var calls atomic.Int32
	source := discoveryFunc(func(_ context.Context, _ registry.Scope) (registry.Subscription, error) {
		if calls.Add(1) == 1 {
			return first, nil
		}
		return second, nil
	})
	b := adapter.NewBuilder(source, "", nil)
	states := make(chan resolver.State, 4)
	errs := make(chan error, 4)
	cc := &recordingConn{states: states, errors: errs}
	res, err := b.Build(resolver.Target{URL: url.URL{Path: "/orders"}}, cc, resolver.BuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer res.Close()

	select {
	case s := <-states:
		if len(s.Endpoints) != 1 || s.Endpoints[0].Addresses[0].Addr != "127.0.0.1:5001" {
			t.Fatalf("unexpected initial state: %+v", s)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for initial state")
	}

	// Simulate unexpected subscription close; resolver must re-subscribe and receive second stream.
	close(first.changes)

	select {
	case <-first.closed:
	case <-time.After(time.Second):
		t.Fatal("old subscription was not closed on reconnect")
	}

	select {
	case s := <-states:
		if len(s.Endpoints) != 1 || s.Endpoints[0].Addresses[0].Addr != "127.0.0.1:5002" {
			t.Fatalf("unexpected recovered state: %+v", s)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("resolver did not resubscribe after updates channel closed")
	}
}

type discoveryFunc func(context.Context, registry.Scope) (registry.Subscription, error)

func (f discoveryFunc) Subscribe(ctx context.Context, scope registry.Scope) (registry.Subscription, error) {
	return f(ctx, scope)
}
