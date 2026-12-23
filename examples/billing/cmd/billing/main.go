// Command billing serves BillingService and consumes the events of orders. Run
// it in examples/billing after the orders example has created its stream.
package main

import (
	"context"
	"log"
	"os/signal"
	"syscall"

	"github.com/nats-io/nats.go"

	"github.com/reisei231/protonats"
	billingv1 "github.com/reisei231/protonats/examples/billing/gen/billing/v1"
	"github.com/reisei231/protonats/examples/billing/internal/handler"
	"github.com/reisei231/protonats/topology"
)

func run(ctx context.Context) error {
	app, err := protonats.New(
		protonats.WithURL(nats.DefaultURL),
		protonats.WithConfig("config.yaml"),
		protonats.WithEnv(),
		protonats.WithTopologyMode(topology.Auto),
	)
	if err != nil {
		return err
	}
	// Billing owns its dead-letter stream. ORDERS belongs to another
	// application: it is only checked, never created or changed.
	billingv1.RegisterServiceTopology(app)
	h := handler.New()
	billingv1.RegisterBillingServiceNATSServer(app, h)
	billingv1.RegisterBillingServiceConsumers(app, h)
	return app.Run(ctx)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}
