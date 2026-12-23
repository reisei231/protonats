// Package handler contains the business logic of the billing example.
package handler

import (
	"context"
	"errors"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/reisei231/protonats"
	billingv1 "github.com/reisei231/protonats/examples/billing/gen/billing/v1"
	ordersv1 "github.com/reisei231/protonats/examples/orders/gen/orders/v1"
	"github.com/reisei231/protonats/status"
)

// Billing keeps invoices in memory.
type Billing struct {
	mu       sync.Mutex
	invoices map[string]bool
	views    int
}

// New returns an empty Billing.
func New() *Billing { return &Billing{invoices: map[string]bool{}} }

// GetInvoice implements billingv1.BillingServiceNATSServer.
func (b *Billing) GetInvoice(_ context.Context, req *billingv1.GetInvoiceRequest) (*billingv1.Invoice, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.invoices[req.Id] {
		return nil, status.Errorf(status.NotFound, "no invoice for order %q", req.Id)
	}
	return &billingv1.Invoice{Id: req.Id}, nil
}

// ProcessOrder implements billingv1.BillingServiceConsumers. Writing the same
// invoice twice is harmless, so redelivery is, too.
func (b *Billing) ProcessOrder(_ context.Context, event *ordersv1.OrderCreated) error {
	switch {
	case event.OrderId == "":
		return protonats.Reject(errors.New("order has no ID"))
	case strings.HasPrefix(event.OrderId, "busy-"):
		return protonats.RetryAfter(10 * time.Second)
	case strings.HasPrefix(event.OrderId, "blocked-"):
		return protonats.DeadLetter(errors.New("order is blocked"))
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.invoices[event.OrderId] = true
	log.Printf("invoice created for order %s", event.OrderId)
	return nil
}

// TrackView implements billingv1.BillingServiceConsumers.
func (b *Billing) TrackView(_ context.Context, event *ordersv1.OrderViewed) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.views++
	log.Printf("order %s viewed, %d views in total", event.OrderId, b.views)
	return nil
}

// Rebuild implements billingv1.BillingServiceConsumers.
func (b *Billing) Rebuild(_ context.Context, event *billingv1.RebuildIndex) error {
	log.Printf("rebuilding the index of %s", event.TenantId)
	return nil
}
