package integration

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/reisei231/protonats"
	"github.com/reisei231/protonats/config"
	ordersv1 "github.com/reisei231/protonats/examples/orders/gen/orders/v1"
	"github.com/reisei231/protonats/health"
	"github.com/reisei231/protonats/jetstream"
	"github.com/reisei231/protonats/topology"
)

func TestHealth(t *testing.T) {
	srv := startServer(t)
	addr := srv.Addr().String()
	app, err := protonats.New(protonats.WithURL(srv.ClientURL()), protonats.WithTopologyMode(topology.Auto), protonats.WithErrorHandler((&errorLog{}).handle),
		protonats.WithNATSOptions(nats.ReconnectWait(20*time.Millisecond)))
	must(t, err)
	ordersv1.RegisterEventsTopology(app)
	release := make(chan struct{})
	ordersv1.RegisterOrderCreatedHandler(app, durable, func(context.Context, *ordersv1.OrderCreated) error { <-release; return nil },
		jetstream.WithSettings(config.Consumer{PullTimeout: new(200 * time.Millisecond)}))
	var dbErr error
	reported := map[string]error{}
	h := health.Handler(app, health.WithTimeout(500*time.Millisecond),
		health.WithCheck("db", func(context.Context) error { return dbErr }),
		health.WithErrorHandler(func(_ context.Context, name string, err error) { reported[name] = err }))
	get := func(path string) (int, string) {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		return w.Code, w.Body.String()
	}
	expect := func(when string, live, ready int) {
		t.Helper()
		if code, _ := get("/livez"); code != live {
			t.Errorf("%s: /livez %d", when, code)
		}
		if code, body := get("/readyz"); code != ready {
			t.Errorf("%s: /readyz %d %s", when, code, body)
		}
	}
	expect("before Start", 200, 503)
	must(t, app.Start(testCtx(t)))
	expect("running", 200, 200)

	dbErr = errors.New("password=hunter2")
	if code, body := get("/readyz"); code != 503 || strings.Contains(body, "hunter2") || !strings.Contains(body, `{"name":"db","ok":false}`) || !errors.Is(reported["db"], dbErr) {
		t.Errorf("failed check: %d %s", code, body)
	}
	dbErr = nil

	js := newJS(t, connect(t, srv))
	must(t, js.DeleteConsumer(testCtx(t), "ORDERS", durable))
	eventually(t, "a deleted consumer to be noticed", func() bool { code, _ := get("/readyz"); return code == 503 })
	expect("consumer deleted", 200, 503)
	plan, err := app.Plan()
	must(t, err)
	apply(t, js, plan)
	eventually(t, "recovery", func() bool { code, _ := get("/readyz"); return code == 200 })

	srv.Shutdown()
	srv.WaitForShutdown()
	expect("server down", 200, 503)
	srv = restartOn(t, addr)
	eventually(t, "reconnect", func() bool {
		code, _ := get("/readyz")
		return code == 200 || code == 503 && !app.Conn().IsClosed() && app.Conn().IsConnected()
	})

	js = newJS(t, connect(t, srv))
	apply(t, js, plan)
	eventually(t, "readiness after the restart", func() bool { code, _ := get("/readyz"); return code == 200 })
	publish(t, js, "1")
	eventually(t, "the event to be taken", func() bool {
		c, err := js.Consumer(testCtx(t), "ORDERS", durable)
		return err == nil && c.CachedInfo().NumAckPending == 1
	})
	stopped := make(chan struct{})
	go func() { defer close(stopped); stop(t, app) }()
	eventually(t, "not ready while stopping", func() bool { code, _ := get("/readyz"); return code == 503 })
	expect("stopping", 200, 503)
	close(release)
	<-stopped
	expect("stopped", 503, 503)
}
