package integration

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	ordersv1 "github.com/reisei231/protonats/examples/orders/gen/orders/v1"
	fixturesv1 "github.com/reisei231/protonats/integration/gen/fixtures/v1"
	"github.com/reisei231/protonats/metadata"
	"github.com/reisei231/protonats/middleware"
	"github.com/reisei231/protonats/pubsub"
)

func subscribeViews(t *testing.T, nc *nats.Conn, h func(context.Context, *ordersv1.OrderViewed) error, opts []pubsub.SubscribeOption, sopts ...pubsub.SubscriberOption) *pubsub.Subscriber {
	t.Helper()
	s := pubsub.NewSubscriber(nc, sopts...)
	ordersv1.RegisterOrderViewedHandler(s, h, opts...)
	must(t, s.Start(testCtx(t)))
	t.Cleanup(func() { stop(t, s) })
	return s
}

func TestFanOutAndQueueGroup(t *testing.T) {
	srv := startServer(t)
	var fan [2]atomic.Int32
	var queue [2]atomic.Int32
	inc := func(n *atomic.Int32) func(context.Context, *ordersv1.OrderViewed) error {
		return func(context.Context, *ordersv1.OrderViewed) error { n.Add(1); return nil }
	}
	for i := range 2 {
		subscribeViews(t, connect(t, srv), inc(&fan[i]), nil)
		subscribeViews(t, connect(t, srv), inc(&queue[i]), []pubsub.SubscribeOption{pubsub.WithQueueGroup("q")})
	}
	nc := connect(t, srv)
	p := ordersv1.NewOrderViewedPublisher(nc)
	for range 100 {
		must(t, p.Publish(testCtx(t), &ordersv1.OrderViewed{OrderId: "1"}))
	}
	eventually(t, "all events", func() bool {
		return fan[0].Load() == 100 && fan[1].Load() == 100 && queue[0].Load()+queue[1].Load() == 100
	})
	if queue[0].Load() == 0 || queue[1].Load() == 0 {
		t.Errorf("queue group did not share: %d and %d", queue[0].Load(), queue[1].Load())
	}
}

func TestCoreDelivery(t *testing.T) {
	srv := startServer(t)
	nc := connect(t, srv)
	log := &errorLog{}
	boom := errors.New("boom")
	got := make(chan *middleware.Delivery, 10)
	subscribeViews(t, nc, func(ctx context.Context, e *ordersv1.OrderViewed) error {
		if e.OrderId == "fail" {
			return boom
		}
		if e.OrderId == "panic" {
			panic(boom)
		}
		d, _ := middleware.DeliveryFrom(ctx)
		if metadata.Incoming(ctx).Get("tenant") != "north" {
			t.Error("metadata is missing")
		}
		got <- d
		return nil
	}, []pubsub.SubscribeOption{pubsub.WithSubject("orders.*")}, pubsub.WithErrorHandler(log.handle))

	p := ordersv1.NewOrderViewedPublisher(nc, pubsub.WithPublisherMiddleware(
		func(ctx context.Context, pub *middleware.Publication, next middleware.PublishHandler) error {
			pub.Header.Set("X-From", "middleware")
			return next(ctx, pub)
		}))
	ctx := metadata.AppendOutgoing(testCtx(t), "tenant", "north")
	for _, id := range []string{"fail", "panic", "ok"} {
		must(t, p.Publish(ctx, &ordersv1.OrderViewed{OrderId: id}, pubsub.WithHeader("X-Test", "1")))
	}
	d := <-got
	if d.Subject != "orders.viewed" || d.Header.Get("X-Test") != "1" || d.Header.Get("X-From") != "middleware" || d.Stream != "" {
		t.Errorf("delivery %+v", d)
	}
	var pe *middleware.PanicError
	if !log.has(boom) || !errors.As(log.all(), &pe) {
		t.Errorf("reported errors: %v", log.all())
	}
	// Events of another type and garbage are reported, not handled.
	must(t, nc.PublishMsg(&nats.Msg{Subject: "orders.viewed", Header: nats.Header{"Protonats-Message-Type": {"x.Y"}}}))
	must(t, nc.Publish("orders.viewed", []byte{0xff}))
	eventually(t, "4 errors", func() bool { log.mu.Lock(); defer log.mu.Unlock(); return len(log.errs) == 4 })
	if err := p.Publish(ctx, &ordersv1.OrderViewed{}, pubsub.WithHeader("Nats-Msg-Id", "1")); err == nil {
		t.Error("a reserved header was accepted")
	}
}

// Events are readable by a standard NATS client that has the schema.
func TestCorePlainSubscriber(t *testing.T) {
	srv := startServer(t)
	nc := connect(t, srv)
	sub, err := nc.SubscribeSync("orders.viewed")
	must(t, err)
	must(t, ordersv1.NewOrderViewedPublisher(nc).Publish(testCtx(t), &ordersv1.OrderViewed{OrderId: "5"}))
	m, err := sub.NextMsg(time.Second)
	must(t, err)
	var e ordersv1.OrderViewed
	must(t, proto.Unmarshal(m.Data, &e))
	if e.OrderId != "5" || m.Header.Get("Protonats-Message-Type") != "orders.v1.OrderViewed" {
		t.Errorf("%v %v", &e, m.Header)
	}
}

func TestCoreStopFinishesReceivedEvents(t *testing.T) {
	srv := startServer(t)
	nc := connect(t, srv)
	var n atomic.Int32
	s := subscribeViews(t, nc, func(context.Context, *ordersv1.OrderViewed) error {
		time.Sleep(5 * time.Millisecond)
		n.Add(1)
		return nil
	}, nil)
	p := ordersv1.NewOrderViewedPublisher(nc)
	for range 50 {
		must(t, p.Publish(testCtx(t), &ordersv1.OrderViewed{}))
	}
	must(t, nc.Flush())
	stop(t, s)
	if n.Load() != 50 {
		t.Errorf("%d of 50 received events were handled", n.Load())
	}
}

// A binding of a message that is not an event has its own publisher.
func TestMethodBoundPublisher(t *testing.T) {
	srv := startServer(t)
	nc := connect(t, srv)
	sub, err := nc.SubscribeSync("billing.rebuild")
	must(t, err)
	must(t, newRebuildPublisher(nc).Publish(testCtx(t), rebuildIndex("north")))
	if _, err := sub.NextMsg(time.Second); err != nil {
		t.Error(err)
	}
	d := fixturesv1.Worker_Everything_Subscription()
	cfg, err := d.Effective(d.Settings)
	must(t, err)
	if cfg.QueueGroup != "" || cfg.Concurrency != 4 {
		t.Errorf("an explicit empty queue group must disable queueing: %+v", cfg)
	}
}

func TestReconnectKeepsSubscriptions(t *testing.T) {
	srv := startServer(t)
	port := srv.Addr().String()
	nc := connect(t, srv, nats.ReconnectWait(20*time.Millisecond), nats.MaxReconnects(-1))
	var n atomic.Int32
	subscribeViews(t, nc, func(context.Context, *ordersv1.OrderViewed) error { n.Add(1); return nil }, nil)
	srv.Shutdown()
	srv.WaitForShutdown()
	restartOn(t, port)
	eventually(t, "reconnect", nc.IsConnected)
	must(t, nc.Flush())
	must(t, ordersv1.NewOrderViewedPublisher(nc).Publish(testCtx(t), &ordersv1.OrderViewed{}))
	eventually(t, "event after reconnect", func() bool { return n.Load() > 0 })
	time.Sleep(100 * time.Millisecond)
	if n.Load() != 1 {
		t.Errorf("the event was handled %d times", n.Load())
	}
}
