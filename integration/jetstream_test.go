package integration

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	natsjs "github.com/nats-io/nats.go/jetstream"

	"github.com/reisei231/protonats"
	"github.com/reisei231/protonats/config"
	ordersv1 "github.com/reisei231/protonats/examples/orders/gen/orders/v1"
	fixturesv1 "github.com/reisei231/protonats/integration/gen/fixtures/v1"
	"github.com/reisei231/protonats/jetstream"
	"github.com/reisei231/protonats/metadata"
	"github.com/reisei231/protonats/middleware"
	"github.com/reisei231/protonats/topology"
)

type orderHandler func(context.Context, *ordersv1.OrderCreated) error

const durable = "test"

// consume starts a consumer of ORDERS with fast redelivery and, unless
// withoutDLQ is set, a dead-letter stream.
func consume(t testing.TB, js natsjs.JetStream, h orderHandler, set config.Consumer, dlq bool, opts ...jetstream.SubscriberOption) *jetstream.Subscriber {
	t.Helper()
	if set.RedeliveryInitialDelay == nil {
		set.RedeliveryInitialDelay, set.RedeliveryMaxDelay = new(20*time.Millisecond), new(100*time.Millisecond)
	}
	set.PullTimeout = new(500 * time.Millisecond)
	s := jetstream.NewSubscriber(js, opts...)
	co := []jetstream.ConsumerOption{jetstream.WithSettings(set)}
	if dlq {
		co = append(co, jetstream.WithDeadLetter("DLQ", "dlq.orders"))
	}
	ordersv1.RegisterOrderCreatedHandler(s, durable, h, co...)
	plan, err := s.Plan()
	must(t, err)
	plan = plan.Add(topology.Plan{Streams: ordersv1.EventsTopology().Streams})
	if dlq {
		plan = plan.Add(dlqPlan())
	}
	apply(t, js, plan)
	must(t, s.Start(testCtx(t)))
	return s
}

func dlqPlan() topology.Plan {
	return topology.Plan{Streams: []topology.StreamSpec{{Name: "DLQ", Subjects: []string{"dlq.>"}}}}
}

func publish(t testing.TB, js natsjs.JetStream, id string, opts ...jetstream.PublishOption) *natsjs.PubAck {
	t.Helper()
	ack, err := ordersv1.NewOrderCreatedPublisher(js).Publish(testCtx(t), &ordersv1.OrderCreated{OrderId: id}, opts...)
	must(t, err)
	return ack
}

func pending(t testing.TB, js natsjs.JetStream) int {
	t.Helper()
	c, err := js.Consumer(testCtx(t), "ORDERS", durable)
	must(t, err)
	i, err := c.Info(testCtx(t))
	must(t, err)
	return int(i.NumPending) + i.NumAckPending
}

func settled(t testing.TB, js natsjs.JetStream) {
	t.Helper()
	eventually(t, "all messages settled", func() bool { return pending(t, js) == 0 })
}

func deadLetters(t testing.TB, js natsjs.JetStream) []*natsjs.RawStreamMsg {
	t.Helper()
	s, err := js.Stream(testCtx(t), "DLQ")
	must(t, err)
	info, err := s.Info(testCtx(t))
	must(t, err)
	var out []*natsjs.RawStreamMsg
	for seq := info.State.FirstSeq; seq > 0 && seq <= info.State.LastSeq; seq++ {
		m, err := s.GetMsg(testCtx(t), seq)
		must(t, err)
		out = append(out, m)
	}
	return out
}

func TestPublisher(t *testing.T) {
	srv := startServer(t)
	js := newJS(t, connect(t, srv))
	p := ordersv1.NewOrderCreatedPublisher(js, jetstream.WithPublishTimeout(300*time.Millisecond))
	if _, err := p.Publish(testCtx(t), &ordersv1.OrderCreated{}); err == nil {
		t.Error("publishing without a stream succeeded")
	}
	apply(t, js, ordersv1.EventsTopology())
	if a := publish(t, js, "1", jetstream.WithMessageID("x")); a.Stream != "ORDERS" || a.Duplicate {
		t.Errorf("ack %+v", a)
	}
	if a := publish(t, js, "1", jetstream.WithMessageID("x")); !a.Duplicate {
		t.Error("the duplicate was stored")
	}
	wrong := ordersv1.NewOrderCreatedPublisher(js, jetstream.WithExpectedStream("OTHER"))
	if _, err := wrong.Publish(testCtx(t), &ordersv1.OrderCreated{}); err == nil {
		t.Error("an unexpected stream was accepted")
	}
}

func TestAutoAckResults(t *testing.T) {
	srv := startServer(t)
	js := newJS(t, connect(t, srv))
	log := &errorLog{}
	var mu sync.Mutex
	seen := map[string]int{}
	var retryAt []time.Time
	errBad := errors.New("bad order")
	s := consume(t, js, func(ctx context.Context, e *ordersv1.OrderCreated) error {
		mu.Lock()
		defer mu.Unlock()
		seen[e.OrderId]++
		switch id := e.OrderId; {
		case id == "reject":
			return protonats.Reject(errBad)
		case id == "dead":
			return protonats.DeadLetter(errBad)
		case id == "later":
			retryAt = append(retryAt, time.Now())
			if len(retryAt) == 1 {
				return protonats.RetryAfter(300 * time.Millisecond)
			}
		case id == "always":
			return errBad
		case id == "panic" && seen[id] == 1:
			panic("once")
		}
		return nil
	}, config.Consumer{MaxProcessingAttempts: new(3)}, true, jetstream.WithErrorHandler(log.handle))
	defer stop(t, s)
	ctx := metadata.AppendOutgoing(metadata.WithCorrelationID(testCtx(t), "corr"), "authorization", "token")
	for _, id := range []string{"ok", "reject", "dead", "later", "always", "panic"} {
		_, err := ordersv1.NewOrderCreatedPublisher(js).Publish(ctx, &ordersv1.OrderCreated{OrderId: id}, jetstream.WithHeader("X-Token", "secret"))
		must(t, err)
	}
	_, err := js.Publish(ctx, "orders.events.created", []byte{0xff, 0xff}) // undecodable
	must(t, err)
	settled(t, js)

	mu.Lock()
	defer mu.Unlock()
	for id, want := range map[string]int{"ok": 1, "reject": 1, "dead": 1, "later": 2, "always": 3, "panic": 2} {
		if seen[id] != want {
			t.Errorf("%s was handled %d times, want %d", id, seen[id], want)
		}
	}
	if d := retryAt[1].Sub(retryAt[0]); d < 300*time.Millisecond {
		t.Errorf("RetryAfter was not respected: %v", d)
	}
	if !log.has(errBad) {
		t.Error("the reject reason was not reported")
	}
	reasons := map[string]*natsjs.RawStreamMsg{}
	for _, m := range deadLetters(t, js) {
		reasons[m.Header.Get("Protonats-Dlq-Reason")] = m
		for k := range m.Header {
			if strings.Contains(strings.ToLower(k), "authorization") || k == "X-Token" {
				t.Errorf("header %s was copied to the dead letter", k)
			}
		}
	}
	if len(reasons) != 3 {
		t.Fatalf("dead-letter reasons %v", reasons)
	}
	h := reasons[jetstream.ReasonMaxAttempts].Header
	if h.Get("Protonats-Dlq-Deliveries") != "3" || h.Get("Protonats-Dlq-Stream") != "ORDERS" || h.Get("Protonats-Dlq-Durable") != durable ||
		h.Get("Protonats-Dlq-Subject") != "orders.events.created" || h.Get("Protonats-Dlq-Error") != "bad%20order" || h.Get("Protonats-Correlation-Id") != "corr" {
		t.Errorf("dead-letter headers %v", h)
	}
	kv, err := js.KeyValue(testCtx(t), jetstream.DefaultDecisionBucket().Name)
	must(t, err)
	eventually(t, "decisions deleted", func() bool {
		_, err := kv.Keys(testCtx(t))
		return errors.Is(err, natsjs.ErrNoKeysFound)
	})
}

// While the DLQ is unavailable the handler is not run again; afterwards the
// original reason arrives, also when the process was restarted in between.
func TestDeadLetterOutageAndRestart(t *testing.T) {
	srv := startServer(t)
	js := newJS(t, connect(t, srv))
	var handled atomic.Int32
	log := &errorLog{}
	h := func(context.Context, *ordersv1.OrderCreated) error {
		handled.Add(1)
		return protonats.DeadLetter(errors.New("original reason"))
	}
	set := config.Consumer{MaxProcessingAttempts: new(5)}
	s := consume(t, js, h, set, true, jetstream.WithErrorHandler(log.handle))
	must(t, js.DeleteStream(testCtx(t), "DLQ"))
	publish(t, js, "1")
	failures := func() int { return strings.Count(log.all().Error(), "dead letter: publish") }
	eventually(t, "several failed transfers", func() bool { return log.all() != nil && failures() >= 3 })
	stop(t, s)
	if n := pending(t, js); n != 1 {
		t.Fatalf("%d messages pending during the outage, want 1", n)
	}

	s = consume(t, js, h, set, true, jetstream.WithErrorHandler(log.handle)) // recreates DLQ
	defer stop(t, s)
	settled(t, js)
	if n := handled.Load(); n != 1 {
		t.Errorf("the handler ran %d times, want 1", n)
	}
	dl := deadLetters(t, js)
	if len(dl) != 1 || dl[0].Header.Get("Protonats-Dlq-Error") != "original%20reason" || dl[0].Header.Get("Protonats-Dlq-Reason") != jetstream.ReasonDeadLetter {
		t.Errorf("dead letters: %+v", dl)
	}
}

// brokenStore fails until it is repaired.
type brokenStore struct {
	mu     sync.Mutex
	broken bool
	m      map[string]jetstream.Decision
}

var errStore = errors.New("store is down")

func (b *brokenStore) Save(_ context.Context, k string, d jetstream.Decision) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.broken {
		return errStore
	}
	b.m[k] = d
	return nil
}

func (b *brokenStore) Load(_ context.Context, k string) (*jetstream.Decision, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.broken {
		return nil, errStore
	}
	if d, ok := b.m[k]; ok {
		return &d, nil
	}
	return nil, nil
}

func (b *brokenStore) Delete(_ context.Context, k string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.m, k)
	return nil
}

func TestDecisionStoreOutage(t *testing.T) {
	srv := startServer(t)
	js := newJS(t, connect(t, srv))
	store := &brokenStore{broken: true, m: map[string]jetstream.Decision{}}
	log := &errorLog{}
	var handled atomic.Int32
	s := consume(t, js, func(_ context.Context, e *ordersv1.OrderCreated) error {
		handled.Add(1)
		if e.OrderId == "retry" {
			return errors.New("again")
		}
		return protonats.DeadLetter(errors.New("x"))
	}, config.Consumer{MaxProcessingAttempts: new(3)}, true, jetstream.WithDecisionStore(store), jetstream.WithErrorHandler(log.handle))
	defer stop(t, s)
	publish(t, js, "dead") // the transfer itself still works
	settled(t, js)
	if n := len(deadLetters(t, js)); n != 1 {
		t.Fatalf("%d dead letters, want 1", n)
	}
	// Redelivered messages wait until it is known whether they were given up.
	publish(t, js, "retry")
	eventually(t, "store errors", func() bool {
		return log.all() != nil && strings.Count(log.all().Error(), "load dead-letter decision") >= 2
	})
	if n := handled.Load(); n != 2 {
		t.Errorf("handler ran %d times during the outage, want 2", n)
	}
	store.mu.Lock()
	store.broken = false
	store.mu.Unlock()
	settled(t, js)
	if n := len(deadLetters(t, js)); n != 2 {
		t.Errorf("%d dead letters, want 2", n)
	}
}

// Deliveries that ended in a crash count as attempts.
func TestInterruptedAttemptsAreLimited(t *testing.T) {
	srv := startServer(t)
	js := newJS(t, connect(t, srv))
	set := config.Consumer{MaxProcessingAttempts: new(2), AckWait: new(200 * time.Millisecond)}
	idle := consume(t, js, func(context.Context, *ordersv1.OrderCreated) error { return nil }, set, true)
	stop(t, idle)
	publish(t, js, "1")
	c, err := js.Consumer(testCtx(t), "ORDERS", durable)
	must(t, err)
	for range 2 { // two processes take the message and die
		m, err := c.Next(natsjs.FetchMaxWait(2 * time.Second))
		must(t, err)
		_ = m
	}
	var handled atomic.Int32
	s := consume(t, js, func(context.Context, *ordersv1.OrderCreated) error { handled.Add(1); return nil }, set, true, jetstream.WithErrorHandler((&errorLog{}).handle))
	defer stop(t, s)
	settled(t, js)
	if handled.Load() != 0 {
		t.Error("the handler ran after the attempt limit")
	}
	if dl := deadLetters(t, js); len(dl) != 1 || dl[0].Header.Get("Protonats-Dlq-Reason") != jetstream.ReasonMaxAttempts {
		t.Errorf("dead letters: %+v", dl)
	}
}

func TestAttemptsWithoutDeadLetter(t *testing.T) {
	srv := startServer(t)
	js := newJS(t, connect(t, srv))
	var handled atomic.Int32
	s := consume(t, js, func(context.Context, *ordersv1.OrderCreated) error {
		handled.Add(1)
		return protonats.DeadLetter(errors.New("no DLQ configured")) // an ordinary error here
	}, config.Consumer{MaxProcessingAttempts: new(3)}, false, jetstream.WithErrorHandler((&errorLog{}).handle))
	defer stop(t, s)
	publish(t, js, "1")
	settled(t, js)
	if n := handled.Load(); n != 3 {
		t.Errorf("handled %d times, want 3", n)
	}
}

type worker struct {
	do    func(context.Context, *fixturesv1.Task, *jetstream.Message) error
	retry func(context.Context, *fixturesv1.Task) error
}

func (w worker) Do(ctx context.Context, e *fixturesv1.Task, m *jetstream.Message) error {
	return w.do(ctx, e, m)
}
func (w worker) Retry(ctx context.Context, e *fixturesv1.Task) error      { return w.retry(ctx, e) }
func (w worker) Scheduled(context.Context, *fixturesv1.Task) error        { return nil }
func (w worker) Everything(ctx context.Context, e *fixturesv1.Ping) error { return nil }

func TestManualAckAndHeartbeat(t *testing.T) {
	srv := startServer(t)
	nc := connect(t, srv)
	js := newJS(t, nc)
	log := &errorLog{}
	var mu sync.Mutex
	runs := map[string]int{}
	app, err := protonats.New(protonats.WithConn(nc), protonats.WithTopologyMode(topology.Auto), protonats.WithErrorHandler(log.handle))
	must(t, err)
	fixturesv1.RegisterFixturesTopology(app)
	fixturesv1.RegisterWorkerConsumers(app, worker{
		do: func(ctx context.Context, e *fixturesv1.Task, m *jetstream.Message) error {
			mu.Lock()
			runs[e.Id]++
			n := runs[e.Id]
			mu.Unlock()
			switch e.Id {
			case "long": // longer than ack_wait; the heartbeat keeps it
				time.Sleep(1500 * time.Millisecond)
			case "nak":
				if n == 1 {
					return m.Nak()
				}
			case "forgotten":
				if n == 1 {
					return nil
				}
			case "term":
				return m.Term()
			}
			if m.Subject() != "fix.js.task" || m.NumDelivered() != uint64(n) || m.StreamSequence() == 0 || m.ConsumerSequence() == 0 || m.Timestamp().IsZero() || m.Headers().Get("Protonats-Version") != "1" {
				t.Errorf("message data: %s %d", m.Subject(), m.NumDelivered())
			}
			if err := m.Ack(); err != nil {
				return err
			}
			if err := m.Nak(); !errors.Is(err, jetstream.ErrSettled) {
				t.Errorf("second decision: %v", err)
			}
			if err := m.InProgress(); !errors.Is(err, jetstream.ErrSettled) {
				t.Errorf("InProgress after Ack: %v", err)
			}
			return nil
		},
		retry: func(ctx context.Context, e *fixturesv1.Task) error {
			d, _ := middleware.DeliveryFrom(ctx)
			mu.Lock()
			defer mu.Unlock()
			runs[d.Subject]++
			return nil
		},
	})
	must(t, app.Start(testCtx(t)))
	p := fixturesv1.NewWorker_Do_Publisher(js)
	for _, id := range []string{"long", "nak", "forgotten", "term"} {
		_, err := p.Publish(testCtx(t), &fixturesv1.Task{Id: id})
		must(t, err)
	}
	for _, s := range []string{"fix.js.retry.a", "fix.js.again"} { // both filters
		_, err := js.Publish(testCtx(t), s, nil)
		must(t, err)
	}
	eventually(t, "all tasks", func() bool {
		c, err := js.Consumer(testCtx(t), "FIX", "do")
		must(t, err)
		i, err := c.Info(testCtx(t))
		must(t, err)
		mu.Lock()
		defer mu.Unlock()
		return i.NumPending == 0 && i.NumAckPending == 0 && runs["fix.js.retry.a"] == 1 && runs["fix.js.again"] == 1
	})
	stop(t, app)
	if runs["long"] != 1 || runs["nak"] != 2 || runs["forgotten"] != 2 || runs["term"] != 1 {
		t.Errorf("runs: %v", runs)
	}
	if !log.has(jetstream.ErrNotSettled) {
		t.Error("the missing decision was not reported")
	}
}

func TestConcurrencyLimitAndSharing(t *testing.T) {
	srv := startServer(t)
	js := newJS(t, connect(t, srv))
	var running, peak, total atomic.Int32
	h := func(context.Context, *ordersv1.OrderCreated) error {
		n := running.Add(1)
		for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
		}
		time.Sleep(5 * time.Millisecond)
		running.Add(-1)
		total.Add(1)
		return nil
	}
	s := consume(t, js, h, config.Consumer{Concurrency: new(4), BatchSize: new(100)}, false)
	defer stop(t, s)
	for range 100 {
		publish(t, js, "x")
	}
	settled(t, js)
	if total.Load() != 100 || peak.Load() > 4 || peak.Load() < 2 {
		t.Errorf("total %d, peak %d", total.Load(), peak.Load())
	}
}

func TestForcedStopDoesNotSettle(t *testing.T) {
	srv := startServer(t)
	js := newJS(t, connect(t, srv))
	started, finished := make(chan struct{}, 1), make(chan struct{}, 1)
	s := consume(t, js, func(ctx context.Context, _ *ordersv1.OrderCreated) error {
		started <- struct{}{}
		<-ctx.Done()
		finished <- struct{}{}
		return ctx.Err()
	}, config.Consumer{AckWait: new(time.Minute)}, false)
	publish(t, js, "1")
	<-started
	ctx, cancel := context.WithTimeout(testCtx(t), 50*time.Millisecond)
	defer cancel()
	if err := s.Stop(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Stop: %v", err)
	}
	<-finished
	time.Sleep(50 * time.Millisecond)
	c, err := js.Consumer(testCtx(t), "ORDERS", durable)
	must(t, err)
	i, err := c.Info(testCtx(t))
	must(t, err)
	if i.NumAckPending != 1 || i.NumRedelivered != 0 {
		t.Errorf("the unfinished message was settled: %+v", i)
	}
}

func TestConsumerSurvivesServerRestart(t *testing.T) {
	dir := t.TempDir()
	keep := func(o *server.Options) { o.StoreDir = dir }
	srv := startServer(t, keep)
	addr := srv.Addr().String()
	nc := connect(t, srv, nats.ReconnectWait(20*time.Millisecond), nats.MaxReconnects(-1))
	js := newJS(t, nc)
	var handled atomic.Int32
	s := consume(t, js, func(context.Context, *ordersv1.OrderCreated) error { handled.Add(1); return nil }, config.Consumer{}, false, jetstream.WithErrorHandler((&errorLog{}).handle))
	publish(t, js, "1")
	settled(t, js)
	srv.Shutdown()
	srv.WaitForShutdown()
	restartOn(t, addr, keep)
	eventually(t, "reconnect", nc.IsConnected)
	eventually(t, "JetStream", func() bool { _, err := js.AccountInfo(testCtx(t)); return err == nil })
	publish(t, js, "2")
	eventually(t, "second event", func() bool { return handled.Load() == 2 })
	settled(t, js)
	stop(t, s)
	if handled.Load() != 2 {
		t.Errorf("handled %d events, want 2", handled.Load())
	}
}
