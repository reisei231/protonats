package integration

import (
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	natsjs "github.com/nats-io/nats.go/jetstream"

	ordersv1 "github.com/reisei231/protonats/examples/orders/gen/orders/v1"
	"github.com/reisei231/protonats/topology"
)

func ordersPlan(change func(*topology.StreamSpec)) topology.Plan {
	p := ordersv1.EventsTopology()
	if change != nil {
		change(&p.Streams[0])
	}
	p.Consumers = []topology.ConsumerSpec{{Stream: "ORDERS", Durable: "d", FilterSubjects: []string{"orders.events.created"}, AckWait: new(time.Second)}}
	return p
}

func TestAutoIsIdempotentAndConcurrent(t *testing.T) {
	js := newJS(t, connect(t, startServer(t)))
	plan := ordersPlan(nil)
	plan.Buckets = []topology.BucketSpec{{Name: "B", Replicas: 1}}
	var wg sync.WaitGroup
	errs := make([]error, 8)
	for i := range errs {
		wg.Go(func() { _, errs[i] = topology.Reconcile(testCtx(t), js, plan, topology.Auto) })
	}
	wg.Wait()
	must(t, errors.Join(errs...))
	diff, err := topology.Reconcile(testCtx(t), js, plan, topology.Auto)
	if err != nil || !diff.Empty() {
		t.Errorf("a repeated run must find nothing: %v %v", diff, err)
	}
}

func TestValidateChangesNothing(t *testing.T) {
	js := newJS(t, connect(t, startServer(t)))
	diff, err := topology.Reconcile(testCtx(t), js, ordersPlan(nil), topology.Validate)
	var te *topology.Error
	if !errors.As(err, &te) || len(diff.Items) != 2 || diff.Items[0].Action != topology.Create {
		t.Fatalf("diff %v, err %v", diff, err)
	}
	if _, err := js.Stream(testCtx(t), "ORDERS"); !errors.Is(err, natsjs.ErrStreamNotFound) {
		t.Errorf("Validate created the stream: %v", err)
	}
	apply(t, js, ordersPlan(nil))
	diff, _ = topology.Reconcile(testCtx(t), js, ordersPlan(func(s *topology.StreamSpec) { s.MaxAge = new(time.Hour) }), topology.Validate)
	if len(diff.Items) != 1 || len(diff.Items[0].Changes) != 1 {
		t.Fatalf("diff %v", diff)
	}
	if c := diff.Items[0].Changes[0]; c.Field != "max_age" || c.Have != "168h0m0s" || c.Want != "1h0m0s" || c.Unsafe == "" {
		t.Errorf("change %+v", c)
	}
	// Manual does not even look.
	if d, err := topology.Reconcile(testCtx(t), js, ordersPlan(func(s *topology.StreamSpec) { s.Name = "NONE" }), topology.Manual); err != nil || !d.Empty() {
		t.Errorf("manual: %v %v", d, err)
	}
}

func TestAutoUpdates(t *testing.T) {
	js := newJS(t, connect(t, startServer(t)))
	apply(t, js, ordersPlan(nil))
	// An administrator tunes a field that Protonats does not manage.
	s, err := js.Stream(testCtx(t), "ORDERS")
	must(t, err)
	cfg := s.CachedInfo().Config
	cfg.MaxMsgSize = 1234
	cfg.MaxMsgs = 5000
	_, err = js.UpdateStream(testCtx(t), cfg)
	must(t, err)

	apply(t, js, ordersPlan(func(s *topology.StreamSpec) {
		s.MaxAge = new(30 * 24 * time.Hour)
		s.Subjects = append(s.Subjects, "orders.more")
	}))
	s, err = js.Stream(testCtx(t), "ORDERS")
	must(t, err)
	got := s.CachedInfo().Config
	if got.MaxAge != 30*24*time.Hour || len(got.Subjects) != 2 || got.MaxMsgSize != 1234 || got.MaxMsgs != 5000 {
		t.Errorf("stream after update: %+v", got)
	}

	shrink := ordersPlan(func(s *topology.StreamSpec) { s.MaxAge = new(time.Hour) })
	shrink.Consumers[0].AckWait = new(7 * time.Second)
	_, err = topology.Reconcile(testCtx(t), js, shrink, topology.Auto)
	var te *topology.Error
	if !errors.As(err, &te) || !strings.Contains(err.Error(), "unsafe") {
		t.Fatalf("a shorter max_age was applied: %v", err)
	}
	c, err := js.Consumer(testCtx(t), "ORDERS", "d")
	must(t, err)
	if c.CachedInfo().Config.AckWait != time.Second {
		t.Error("a refused plan was applied in part")
	}
	apply(t, js, shrink, topology.AllowUnsafe("ORDERS"))
	c, err = js.Consumer(testCtx(t), "ORDERS", "d")
	must(t, err)
	if c.CachedInfo().Config.AckWait != 7*time.Second {
		t.Error("ack_wait was not updated")
	}
	memory := ordersPlan(func(s *topology.StreamSpec) { s.Storage = new(natsjs.MemoryStorage) })
	if _, err := topology.Reconcile(testCtx(t), js, memory, topology.Auto, topology.AllowUnsafe("ORDERS")); !errors.As(err, &te) {
		t.Errorf("an immutable field was accepted: %v", err)
	}
}

func TestExternalStreams(t *testing.T) {
	js := newJS(t, connect(t, startServer(t)))
	plan := topology.Plan{External: []topology.ExternalStream{{Name: "ORDERS", Subjects: []string{"orders.events.created"}}}}
	_, err := topology.Reconcile(testCtx(t), js, plan, topology.Auto)
	var te *topology.Error
	if !errors.As(err, &te) || te.Diff.Items[0].Action != topology.Missing || !te.Diff.Items[0].External {
		t.Fatalf("missing external stream: %v", err)
	}
	if _, err := js.Stream(testCtx(t), "ORDERS"); !errors.Is(err, natsjs.ErrStreamNotFound) {
		t.Error("Auto created an external stream")
	}
	_, err = js.CreateStream(testCtx(t), natsjs.StreamConfig{Name: "ORDERS", Subjects: []string{"other"}})
	must(t, err)
	if _, err = topology.Reconcile(testCtx(t), js, plan, topology.Auto); !errors.As(err, &te) {
		t.Errorf("an external stream without the subject was accepted: %v", err)
	}
}

func TestMergeConflicts(t *testing.T) {
	c := topology.ConsumerSpec{Stream: "S", Durable: "d"}
	for name, p := range map[string]topology.Plan{
		"declared twice":        {Streams: []topology.StreamSpec{{Name: "S", Subjects: []string{"a"}}, {Name: "S", Subjects: []string{"b"}}}},
		"overlapping subjects":  {Streams: []topology.StreamSpec{{Name: "S", Subjects: []string{"a.*"}}, {Name: "T", Subjects: []string{"a.b"}}}},
		"used by two consumers": {Consumers: []topology.ConsumerSpec{c, c}},
		"does not capture":      {Streams: []topology.StreamSpec{{Name: "S", Subjects: []string{"a"}}}, External: []topology.ExternalStream{{Name: "S", Subjects: []string{"b"}}}},
		"subjects are required": {Streams: []topology.StreamSpec{{Name: "S"}}},
		"mutually exclusive":    {Consumers: []topology.ConsumerSpec{{Stream: "S", Durable: "d", AckWait: new(time.Second), Backoff: []time.Duration{1}}}},
		"must be positive":      {Consumers: []topology.ConsumerSpec{{Stream: "S", Durable: "d", AckWait: new(time.Duration(0))}}},
		"more entries than":     {Consumers: []topology.ConsumerSpec{{Stream: "S", Durable: "d", MaxDeliver: new(1), Backoff: []time.Duration{1, 2}}}},
		"not exceed max_age":    {Streams: []topology.StreamSpec{{Name: "S", Subjects: []string{"a"}, MaxAge: new(time.Second), DuplicateWindow: new(time.Minute)}}},
		"forbidden character":   {Streams: []topology.StreamSpec{{Name: "S.T", Subjects: []string{"a"}}}},
	} {
		if _, err := topology.Merge(p); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("%s: %v", name, err)
		}
	}
}
