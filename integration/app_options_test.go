package integration

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	natsjs "github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/reisei231/protonats"
	billingv1 "github.com/reisei231/protonats/examples/billing/gen/billing/v1"
	ordersv1 "github.com/reisei231/protonats/examples/orders/gen/orders/v1"
	"github.com/reisei231/protonats/jetstream"
	"github.com/reisei231/protonats/middleware"
	"github.com/reisei231/protonats/pubsub"
	"github.com/reisei231/protonats/rpc"
	"github.com/reisei231/protonats/status"
	"github.com/reisei231/protonats/topology"
)

// Every option of App reaches the component it configures.
func TestAppOptions(t *testing.T) {
	srv := startServer(t)
	js := newJS(t, connect(t, srv))
	apply(t, js, ordersv1.EventsTopology())

	var server, client, consumer atomic.Int32
	b := newBilling()
	app, err := protonats.New(
		protonats.WithURL(srv.ClientURL()),
		protonats.WithNATSOptions(nats.Name("billing-app")),
		protonats.WithTopologyMode(topology.Auto),
		protonats.WithErrorHandler((&errorLog{}).handle),
		protonats.WithUnaryServerMiddleware(func(ctx context.Context, _ middleware.RPCInfo, m proto.Message, next middleware.UnaryHandler) (proto.Message, error) {
			if server.Add(1) == 1 {
				return nil, status.New(status.Unavailable, "warming up")
			}
			return next(ctx, m)
		}),
		protonats.WithUnaryClientMiddleware(func(ctx context.Context, _ middleware.RPCInfo, m proto.Message, next middleware.UnaryHandler) (proto.Message, error) {
			client.Add(1)
			return next(ctx, m)
		}),
		protonats.WithConsumerMiddleware(func(ctx context.Context, d *middleware.Delivery, next middleware.ConsumeHandler) error {
			consumer.Add(1)
			if d.Method == "ProcessOrder" {
				return protonats.DeadLetter(errors.New("secret detail"))
			}
			return next(ctx, d)
		}),
		protonats.WithJetStreamOptions(
			jetstream.WithDecisionBucket(topology.BucketSpec{Name: "CUSTOM", TTL: time.Hour}),
			jetstream.WithDeadLetterReason(func(error) string { return "redacted" }),
		),
	)
	must(t, err)
	if app.Conn().Opts.Name != "billing-app" {
		t.Error("NATS options were ignored")
	}
	register(app, b)
	c := billingv1.NewBillingServiceNATSClient(app.RPCClient())
	must(t, app.Start(testCtx(t)))
	defer stop(t, app)

	// The contract allows three attempts; the first one fails.
	if _, err := c.GetInvoice(testCtx(t), &billingv1.GetInvoiceRequest{Id: "1"}); err != nil {
		t.Error(err)
	}
	if server.Load() != 2 || client.Load() != 1 {
		t.Errorf("server middleware ran %d times, client middleware %d times; want 2 and 1", server.Load(), client.Load())
	}
	must(t, ordersv1.NewOrderViewedPublisher(app.Conn()).Publish(testCtx(t), &ordersv1.OrderViewed{OrderId: "v"}))
	if <-b.views != "v" {
		t.Error("wrong view")
	}
	_, err = ordersv1.NewOrderCreatedPublisher(app.JetStream()).Publish(testCtx(t), &ordersv1.OrderCreated{OrderId: "1"})
	must(t, err)
	s, err := js.Stream(testCtx(t), "BILLING_DLQ")
	must(t, err)
	var m *natsjs.RawStreamMsg
	eventually(t, "dead letter", func() bool { m, err = s.GetLastMsgForSubject(testCtx(t), "billing.dlq.orders"); return err == nil })
	if got := m.Header.Get("Protonats-Dlq-Error"); got != "redacted" {
		t.Errorf("stored error %q", got)
	}
	if _, err := js.KeyValue(testCtx(t), "CUSTOM"); err != nil {
		t.Errorf("custom bucket: %v", err)
	}
	if consumer.Load() != 2 {
		t.Errorf("consumer middleware ran %d times, want 2", consumer.Load())
	}
}

// The shared client follows the same configuration, including ENV.
func TestAppClientConfiguration(t *testing.T) {
	srv := startServer(t)
	nc := connect(t, srv)
	var calls atomic.Int32
	_, err := nc.Subscribe("billing.invoice.get", func(m *nats.Msg) {
		calls.Add(1)
		_ = m.RespondMsg(&nats.Msg{Header: nats.Header{"Protonats-Version": {"1"}, "Protonats-Status": {"14"}}})
	})
	must(t, err)
	must(t, nc.Flush())
	t.Setenv("PROTONATS_SERVICES__BILLING_V1_BILLINGSERVICE__METHODS__GETINVOICE__MAX_ATTEMPTS", "2")
	path := configFile(t, "protonats: {services: {billing.v1.BillingService: {methods: {GetInvoice: {max_attempts: 5, initial_backoff: 1ms}}}}}")
	app, err := protonats.New(protonats.WithConn(nc), protonats.WithConfig(path), protonats.WithEnv())
	must(t, err)
	c := billingv1.NewBillingServiceNATSClient(app.RPCClient())
	must(t, app.Start(testCtx(t))) // the service name is known through the client
	defer stop(t, app)
	if _, err := c.GetInvoice(testCtx(t), &billingv1.GetInvoiceRequest{}); !errors.Is(err, status.ErrUnavailable) || calls.Load() != 2 {
		t.Errorf("%d calls, %v; want 2 from ENV", calls.Load(), err)
	}
	calls.Store(0)
	if _, _ = c.GetInvoice(testCtx(t), &billingv1.GetInvoiceRequest{}, rpc.WithMaxAttempts(4)); calls.Load() != 4 {
		t.Errorf("%d calls, want 4 from the call option", calls.Load())
	}
}

func TestShutdownTimeoutAndUnsafeChanges(t *testing.T) {
	srv := startServer(t)
	nc := connect(t, srv)
	js := newJS(t, nc)
	_, err := js.CreateStream(testCtx(t), natsjs.StreamConfig{Name: "ORDERS", Subjects: []string{"orders.events.>"}}) // no max_age yet
	must(t, err)
	started := make(chan struct{}, 1)
	run := func(opts ...protonats.Option) error {
		app, err := protonats.New(append(opts, protonats.WithConn(nc), protonats.WithTopologyMode(topology.Auto), protonats.WithShutdownTimeout(50*time.Millisecond))...)
		must(t, err)
		ordersv1.RegisterEventsTopology(app)
		ordersv1.RegisterOrderViewedHandler(app, func(context.Context, *ordersv1.OrderViewed) error {
			started <- struct{}{}
			time.Sleep(300 * time.Millisecond) // ignores its context
			return nil
		}, pubsub.WithConcurrency(2))
		ctx, cancel := context.WithCancel(testCtx(t))
		defer cancel()
		go func() {
			for ctx.Err() == nil {
				_ = ordersv1.NewOrderViewedPublisher(nc).Publish(ctx, &ordersv1.OrderViewed{})
				select {
				case <-started:
					cancel()
				case <-time.After(20 * time.Millisecond):
				}
			}
		}()
		return app.Run(ctx)
	}
	if err := run(); err == nil || !strings.Contains(err.Error(), "max_age") {
		t.Errorf("a new max_age needs consent: %v", err)
	}
	if err := run(protonats.WithUnsafeTopologyChanges("ORDERS")); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Run must report handlers that did not finish: %v", err)
	}
}
