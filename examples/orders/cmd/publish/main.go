// Command publish creates the ORDERS stream and publishes two events.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	ordersv1 "github.com/reisei231/protonats/examples/orders/gen/orders/v1"
	pnjs "github.com/reisei231/protonats/jetstream"
	"github.com/reisei231/protonats/topology"
)

func run(ctx context.Context, orderID string) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	nc, err := nats.Connect(nats.DefaultURL)
	if err != nil {
		return err
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		return err
	}
	// The orders application owns the stream declared in its contract.
	if _, err := topology.Reconcile(ctx, js, ordersv1.EventsTopology(), topology.Auto); err != nil {
		return err
	}
	ack, err := ordersv1.NewOrderCreatedPublisher(js).Publish(ctx,
		&ordersv1.OrderCreated{OrderId: orderID, TenantId: "north"},
		pnjs.WithMessageID("order-created-"+orderID)) // repeating the command is safe
	if err != nil {
		return err
	}
	fmt.Printf("stored in %s as #%d (duplicate: %v)\n", ack.Stream, ack.Sequence, ack.Duplicate)

	if err := ordersv1.NewOrderViewedPublisher(nc).Publish(ctx, &ordersv1.OrderViewed{OrderId: orderID}); err != nil {
		return err
	}
	return nc.FlushWithContext(ctx)
}

func main() {
	id := "42"
	if len(os.Args) > 1 {
		id = os.Args[1]
	}
	if err := run(context.Background(), id); err != nil {
		log.Fatal(err)
	}
}
