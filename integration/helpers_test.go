// Package integration tests Protonats against an embedded NATS server. It is a
// separate module, so that the server does not become a dependency of the
// library.
package integration

import (
	"context"
	"errors"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	billingv1 "github.com/reisei231/protonats/examples/billing/gen/billing/v1"
	"github.com/reisei231/protonats/topology"
)

func startServer(t testing.TB, change ...func(*server.Options)) *server.Server {
	t.Helper()
	o := &server.Options{Host: "127.0.0.1", Port: server.RANDOM_PORT, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true}
	for _, f := range change {
		f(o)
	}
	s, err := server.NewServer(o)
	if err != nil {
		t.Fatal(err)
	}
	s.Start()
	if !s.ReadyForConnections(10 * time.Second) {
		t.Fatal("server is not ready")
	}
	t.Cleanup(func() { s.Shutdown(); s.WaitForShutdown() })
	return s
}

func connect(t testing.TB, s *server.Server, opts ...nats.Option) *nats.Conn {
	t.Helper()
	nc, err := nats.Connect(s.ClientURL(), opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	return nc
}

func newJS(t testing.TB, nc *nats.Conn) jetstream.JetStream {
	t.Helper()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	return js
}

func testCtx(t testing.TB) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func apply(t testing.TB, js jetstream.JetStream, p topology.Plan, opts ...topology.Option) {
	t.Helper()
	_, err := topology.Reconcile(testCtx(t), js, p, topology.Auto, opts...)
	must(t, err)
}

func stop(t testing.TB, x interface{ Stop(context.Context) error }) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	must(t, x.Stop(ctx))
}

func eventually(t testing.TB, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatalf("timed out waiting: %s", what)
}

// errorLog collects errors given to an ErrorHandler.
type errorLog struct {
	mu   sync.Mutex
	errs []error
}

func (l *errorLog) handle(_ context.Context, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.errs = append(l.errs, err)
}

func (l *errorLog) all() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return errors.Join(l.errs...)
}

func (l *errorLog) has(target error) bool { return errors.Is(l.all(), target) }

func restartOn(t testing.TB, addr string, change ...func(*server.Options)) *server.Server {
	t.Helper()
	_, p, err := net.SplitHostPort(addr)
	must(t, err)
	port, err := strconv.Atoi(p)
	must(t, err)
	return startServer(t, append(change, func(o *server.Options) { o.Port = port })...)
}

func newRebuildPublisher(nc *nats.Conn) *billingv1.BillingService_Rebuild_Publisher {
	return billingv1.NewBillingService_Rebuild_Publisher(nc)
}

func rebuildIndex(tenant string) *billingv1.RebuildIndex {
	return &billingv1.RebuildIndex{TenantId: tenant}
}
