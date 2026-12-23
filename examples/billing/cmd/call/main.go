// Command call asks BillingService for an invoice.
package main

import (
	"context"
	"fmt"
	"log"
	"os"

	"github.com/nats-io/nats.go"

	billingv1 "github.com/reisei231/protonats/examples/billing/gen/billing/v1"
	"github.com/reisei231/protonats/rpc"
)

func run(ctx context.Context, id string) error {
	nc, err := nats.Connect(nats.DefaultURL)
	if err != nil {
		return err
	}
	defer nc.Close()
	invoice, err := billingv1.NewBillingServiceNATSClient(rpc.NewClient(nc)).GetInvoice(ctx, &billingv1.GetInvoiceRequest{Id: id})
	if err != nil {
		return err
	}
	fmt.Println("invoice", invoice.Id)
	return nil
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
