package integration

import (
	"context"
	"strings"
	"testing"

	fixturesv1 "github.com/reisei231/protonats/integration/gen/fixtures/v1"
	"github.com/reisei231/protonats/jetstream"
	"github.com/reisei231/protonats/middleware"
	"github.com/reisei231/protonats/pubsub"
)

func TestSubjectTemplateJetStream(t *testing.T) {
	js := newJS(t, connect(t, startServer(t)))
	apply(t, js, fixturesv1.FixturesTopology())
	type event struct{ subject, handler string }
	got := make(chan event, 10)
	record := func(handler string) func(context.Context, *fixturesv1.Moved) error {
		return func(ctx context.Context, _ *fixturesv1.Moved) error {
			d, _ := middleware.DeliveryFrom(ctx)
			got <- event{d.Subject, handler}
			return nil
		}
	}
	s := jetstream.NewSubscriber(js)
	fixturesv1.RegisterMovedHandler(s, "all", record("all"))
	fixturesv1.RegisterMovedHandler(s, "north", record("north"), jetstream.WithFilter("fix.js.moved.REGION_NORTH.>"))
	plan, err := s.Plan()
	must(t, err)
	apply(t, js, plan)
	must(t, s.Start(testCtx(t)))
	defer stop(t, s)

	var template string
	p := fixturesv1.NewMovedPublisher(js, jetstream.WithPublisherMiddleware(func(ctx context.Context, p *middleware.Publication, next middleware.PublishHandler) error {
		template = p.Template
		return next(ctx, p)
	}))
	north := &fixturesv1.Moved{Region: fixturesv1.Moved_REGION_NORTH, Task: &fixturesv1.Task{Id: "t-1"}, Level: new(int64(0))}
	_, err = p.Publish(testCtx(t), north)
	must(t, err)
	if a, b := <-got, <-got; a.subject != "fix.js.moved.REGION_NORTH.t-1.0" || b.subject != a.subject || a.handler == b.handler {
		t.Errorf("got %v and %v", a, b)
	}
	if template != fixturesv1.MovedSubject || fixturesv1.MovedSubjectPattern != "fix.js.moved.*.*.*" {
		t.Errorf("template %q, pattern %q", template, fixturesv1.MovedSubjectPattern)
	}
	for want, m := range map[string]*fixturesv1.Moved{
		"{level} is not set":           {Task: &fixturesv1.Task{Id: "x"}},
		"{task.id} is not set":         {Level: new(int64(1))},
		"{task.id} is empty":           {Task: &fixturesv1.Task{}, Level: new(int64(1))},
		"{task.id} contains a dot":     {Task: &fixturesv1.Task{Id: "a.b"}, Level: new(int64(1))},
		"{region} has an unknown enum": {Region: 9, Task: &fixturesv1.Task{Id: "x"}, Level: new(int64(1))},
	} {
		if _, err := p.Publish(testCtx(t), m); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("error %v, want %q", err, want)
		}
	}
}

func TestSubjectTemplateCore(t *testing.T) {
	nc := connect(t, startServer(t))
	got := make(chan string, 1)
	s := pubsub.NewSubscriber(nc)
	fixturesv1.RegisterSeenHandler(s, func(ctx context.Context, _ *fixturesv1.Seen) error {
		d, _ := middleware.DeliveryFrom(ctx)
		got <- d.Subject
		return nil
	})
	must(t, s.Start(testCtx(t)))
	defer stop(t, s)
	p := fixturesv1.NewSeenPublisher(nc)
	if err := p.Publish(testCtx(t), &fixturesv1.Seen{By: ">"}); err == nil {
		t.Error("a wildcard was accepted")
	}
	must(t, p.Publish(testCtx(t), &fixturesv1.Seen{By: "ada"}))
	if s := <-got; s != "fix.seen.ada" {
		t.Errorf("subject %q", s)
	}
}
