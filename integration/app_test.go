package integration

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	natsjs "github.com/nats-io/nats.go/jetstream"

	"github.com/reisei231/protonats"
	"github.com/reisei231/protonats/config"
	billingv1 "github.com/reisei231/protonats/examples/billing/gen/billing/v1"
	ordersv1 "github.com/reisei231/protonats/examples/orders/gen/orders/v1"
	"github.com/reisei231/protonats/rpc"
	"github.com/reisei231/protonats/topology"
)

type billing struct {
	orders chan string
	views  chan string
}

func newBilling() billing { return billing{make(chan string, 100), make(chan string, 100)} }

func (b billing) GetInvoice(_ context.Context, r *billingv1.GetInvoiceRequest) (*billingv1.Invoice, error) {
	return &billingv1.Invoice{Id: r.Id}, nil
}
func (b billing) ProcessOrder(_ context.Context, e *ordersv1.OrderCreated) error {
	b.orders <- e.OrderId
	return nil
}
func (b billing) TrackView(_ context.Context, e *ordersv1.OrderViewed) error {
	b.views <- e.OrderId
	return nil
}
func (b billing) Rebuild(context.Context, *billingv1.RebuildIndex) error { return nil }

func register(app *protonats.App, b billing) {
	billingv1.RegisterServiceTopology(app)
	billingv1.RegisterBillingServiceNATSServer(app, b)
	billingv1.RegisterBillingServiceConsumers(app, b)
}

func configFile(t *testing.T, s string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "config.yaml")
	must(t, os.WriteFile(p, []byte(s), 0o600))
	return p
}

const concurrencyKey = "PROTONATS_SERVICES__BILLING_V1_BILLINGSERVICE__CONSUMERS__PROCESSORDER__CONCURRENCY"

// clientGoroutines counts goroutines of nats.go and Protonats that do not
// belong to the embedded server or to the test itself.
func clientGoroutines() int {
	buf := make([]byte, 4<<20)
	n := 0
	for g := range strings.SplitSeq(string(buf[:runtime.Stack(buf, true)]), "\n\n") {
		if strings.Contains(g, "nats-server") || strings.Contains(g, "integration.Test") {
			continue
		}
		if strings.Contains(g, "nats.go") || strings.Contains(g, "reisei231/protonats") {
			n++
		}
	}
	return n
}

func TestAppEndToEnd(t *testing.T) {
	srv := startServer(t)
	nc := connect(t, srv)
	js := newJS(t, nc)
	apply(t, js, ordersv1.EventsTopology())
	before := clientGoroutines()

	path := configFile(t, `
protonats:
  services:
    billing.v1.BillingService:
      consumers:
        ProcessOrder: {ack_wait: 60s, concurrency: 20}
`)
	start := func(t *testing.T, b billing) (*protonats.App, func()) {
		app, err := protonats.New(protonats.WithURL(srv.ClientURL()), protonats.WithConfig(path), protonats.WithEnv(), protonats.WithTopologyMode(topology.Auto))
		must(t, err)
		register(app, b)
		plan, err := app.Plan()
		must(t, err)
		if len(plan.Streams) != 1 || len(plan.External) != 1 || plan.External[0].Name != "ORDERS" || len(plan.Consumers) != 1 {
			t.Errorf("plan:\n%s", plan)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- app.Run(ctx) }()
		c := billingv1.NewBillingServiceNATSClient(rpc.NewClient(nc))
		eventually(t, "RPC", func() bool {
			_, err := c.GetInvoice(testCtx(t), &billingv1.GetInvoiceRequest{Id: "1"})
			return err == nil
		})
		return app, func() { cancel(); must(t, <-done) }
	}

	t.Setenv(concurrencyKey, "3")
	b := newBilling()
	app, shutdown := start(t, b)
	publish(t, js, "1")
	must(t, ordersv1.NewOrderViewedPublisher(nc).Publish(testCtx(t), &ordersv1.OrderViewed{OrderId: "1"}))
	if <-b.orders != "1" || <-b.views != "1" {
		t.Error("wrong events")
	}
	c, err := js.Consumer(testCtx(t), "ORDERS", "billing-orders")
	must(t, err)
	if got := c.CachedInfo().Config; got.AckWait != time.Minute || got.MaxAckPending != 100 || got.MaxDeliver != -1 {
		t.Errorf("consumer: %+v", got)
	}
	created := c.CachedInfo().Created
	shutdown()
	if !app.Conn().IsClosed() {
		t.Error("App left its own connection open")
	}

	publish(t, js, "2") // nobody is running
	b = newBilling()
	_, shutdown = start(t, b)
	if got := <-b.orders; got != "2" {
		t.Errorf("after the restart got order %s, want 2", got)
	}
	shutdown()
	if len(b.orders) != 0 {
		t.Error("an acknowledged event was delivered again")
	}
	c, err = js.Consumer(testCtx(t), "ORDERS", "billing-orders")
	must(t, err)
	if !c.CachedInfo().Created.Equal(created) {
		t.Error("the durable was recreated")
	}
	// The embedded server shares the process; count only client-side stacks.
	eventually(t, "no leaked goroutines", func() bool { return clientGoroutines() <= before })
}

func TestAppRefusesBadConfiguration(t *testing.T) {
	srv := startServer(t)
	apply(t, newJS(t, connect(t, srv)), ordersv1.EventsTopology())
	consumer := func(c config.Consumer) protonats.Option {
		return protonats.WithOverrides(config.Config{Services: map[string]config.Service{
			"billing.v1.BillingService": {Consumers: map[string]config.Consumer{"ProcessOrder": c}},
		}})
	}
	method := func(name string, m config.Method) protonats.Option {
		return protonats.WithOverrides(config.Config{Services: map[string]config.Service{
			"billing.v1.BillingService": {Methods: map[string]config.Method{name: m}},
		}})
	}
	for want, opt := range map[string]protonats.Option{
		"dead_letter requires max_deliver": consumer(config.Consumer{MaxDeliver: new(5)}),
		"positive max_processing_attempts": consumer(config.Consumer{MaxProcessingAttempts: new(0)}),
		"concurrency must be at least 1":   consumer(config.Consumer{Concurrency: new(0)}),
		"queue_group applies to Core":      consumer(config.Consumer{QueueGroup: new("x")}),
		"mutually exclusive":               consumer(config.Consumer{Backoff: []time.Duration{time.Second}}),
		"timeout must be positive":         method("GetInvoice", config.Method{Timeout: new(time.Duration(0))}),
		`has no RPC method "GetInvoce"`:    method("GetInvoce", config.Method{}),
	} {
		app, err := protonats.New(protonats.WithURL(srv.ClientURL()), protonats.WithTopologyMode(topology.Auto), opt)
		must(t, err)
		register(app, newBilling())
		if err := app.Start(testCtx(t)); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("want %q, got %v", want, err)
		}
		if n := app.Conn().NumSubscriptions(); n > 1 { // the JetStream reply inbox
			t.Errorf("%q: %d subscriptions are left", want, n)
		}
		stop(t, app)
	}
	if _, err := protonats.New(protonats.WithConfig("missing.yaml")); err == nil {
		t.Error("a missing file was ignored")
	}
}

func TestAppModes(t *testing.T) {
	srv := startServer(t)
	nc := connect(t, srv)
	js := newJS(t, nc)
	start := func(m topology.Mode) error {
		app, err := protonats.New(protonats.WithConn(nc), protonats.WithTopologyMode(m))
		must(t, err)
		register(app, newBilling())
		err = app.Start(testCtx(t))
		stop(t, app)
		return err
	}
	var te *topology.Error
	if err := start(topology.Auto); !errors.As(err, &te) || !strings.Contains(err.Error(), "missing external stream ORDERS") {
		t.Errorf("auto without ORDERS: %v", err)
	}
	if err := start(topology.Manual); err == nil {
		t.Error("manual mode started without a consumer")
	}
	if n := nc.NumSubscriptions(); n > 1 {
		t.Errorf("%d subscriptions are left after a failed start", n)
	}
	apply(t, js, ordersv1.EventsTopology())
	if err := start(topology.Validate); !errors.As(err, &te) {
		t.Errorf("validate on an incomplete server: %v", err)
	}
	if _, err := js.Stream(testCtx(t), "BILLING_DLQ"); !errors.Is(err, natsjs.ErrStreamNotFound) {
		t.Error("validate created a stream")
	}
	for _, m := range []topology.Mode{topology.Auto, topology.Validate, topology.Manual} {
		must(t, start(m))
	}
	if nc.IsClosed() {
		t.Error("App closed a connection it does not own")
	}
}

func TestAppErrorsHideCredentials(t *testing.T) {
	_, err := protonats.New(protonats.WithURL("nats://user:hunter2@127.0.0.1:1/%zz"))
	if err == nil || strings.Contains(err.Error(), "hunter2") {
		t.Errorf("error: %v", err)
	}
}

func TestRunEndsWhenConnectionIsClosed(t *testing.T) {
	srv := startServer(t)
	app, err := protonats.New(protonats.WithURL(srv.ClientURL()))
	must(t, err)
	done := make(chan error, 1)
	go func() { done <- app.Run(testCtx(t)) }()
	time.Sleep(100 * time.Millisecond)
	app.Conn().Close()
	select {
	case err := <-done:
		if err == nil {
			t.Error("Run returned nil")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not notice the closed connection")
	}
}
