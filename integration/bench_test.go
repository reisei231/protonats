package integration

import (
	"context"
	"math"
	"sync"
	"testing"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/reisei231/protonats/config"
	ordersv1 "github.com/reisei231/protonats/examples/orders/gen/orders/v1"
	usersv1 "github.com/reisei231/protonats/examples/quickstart/gen/users/v1"
	fixturesv1 "github.com/reisei231/protonats/integration/gen/fixtures/v1"
)

func BenchmarkRPC(b *testing.B) {
	srv := startServer(b)
	serveUsers(b, connect(b, srv), func(_ context.Context, r *usersv1.GetUserRequest) (*usersv1.User, error) {
		return &usersv1.User{Id: r.Id}, nil
	})
	c := users(connect(b, srv))
	req := &usersv1.GetUserRequest{Id: "42"}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := c.GetUser(context.Background(), req); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkPlainRequest is the baseline: the same payloads through nats.go.
func BenchmarkPlainRequest(b *testing.B) {
	srv := startServer(b)
	_, err := connect(b, srv).QueueSubscribe("plain", "q", func(m *nats.Msg) {
		var r usersv1.GetUserRequest
		_ = proto.Unmarshal(m.Data, &r)
		body, _ := proto.Marshal(&usersv1.User{Id: r.Id})
		_ = m.Respond(body)
	})
	must(b, err)
	nc := connect(b, srv)
	b.ReportAllocs()
	for b.Loop() {
		ctx, cancel := context.WithTimeout(context.Background(), config.DefaultRPCTimeout)
		body, _ := proto.Marshal(&usersv1.GetUserRequest{Id: "42"})
		m, err := nc.RequestWithContext(ctx, "plain", body)
		cancel()
		if err != nil {
			b.Fatal(err)
		}
		_ = proto.Unmarshal(m.Data, new(usersv1.User))
	}
}

func BenchmarkCorePublish(b *testing.B) {
	p := ordersv1.NewOrderViewedPublisher(connect(b, startServer(b)))
	b.ReportAllocs()
	for b.Loop() {
		if err := p.Publish(context.Background(), &ordersv1.OrderViewed{OrderId: "42"}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkJetStreamPublish(b *testing.B) {
	js := newJS(b, connect(b, startServer(b)))
	apply(b, js, ordersv1.EventsTopology())
	b.ReportAllocs()
	for b.Loop() {
		publish(b, js, "42")
	}
}

func BenchmarkJetStreamConsume(b *testing.B) {
	js := newJS(b, connect(b, startServer(b)))
	var wg sync.WaitGroup
	s := consume(b, js, func(context.Context, *ordersv1.OrderCreated) error { wg.Done(); return nil },
		config.Consumer{Concurrency: new(64), BatchSize: new(64)}, false)
	defer stop(b, s)
	body, _ := proto.Marshal(&ordersv1.OrderCreated{OrderId: "42"})
	b.ReportAllocs()
	wg.Add(b.N)
	for range b.N {
		if _, err := js.PublishAsync("orders.events.created", body); err != nil {
			b.Fatal(err)
		}
	}
	wg.Wait()
}

// BenchmarkStream measures one message of a long stream.
func BenchmarkStream(b *testing.B) {
	srv := startServer(b)
	serveCounter(b, connect(b, srv), countAll)
	s, err := counterClient(connect(b, srv)).Count(context.Background(), &fixturesv1.CountRequest{To: math.MaxInt32})
	must(b, err)
	defer s.Close()
	b.ReportAllocs()
	for b.Loop() {
		if _, err := s.Recv(); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkStreamOpen measures opening a stream and reading it to its end.
func BenchmarkStreamOpen(b *testing.B) {
	srv := startServer(b)
	serveCounter(b, connect(b, srv), countAll)
	c := counterClient(connect(b, srv))
	b.ReportAllocs()
	for b.Loop() {
		s, err := c.Count(context.Background(), &fixturesv1.CountRequest{To: 1})
		must(b, err)
		if n, err := collect(s); err != nil || len(n) != 1 {
			b.Fatal(n, err)
		}
	}
}
