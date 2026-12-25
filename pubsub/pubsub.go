// Package pubsub implements typed events over NATS Core.
//
// Core NATS delivers at most once: an event published while nobody listens, or
// while a subscriber is overloaded or disconnected, is lost. Use the jetstream
// package when that is not acceptable.
package pubsub

import (
	"context"
	"errors"
	"fmt"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/reisei231/protonats/config"
	"github.com/reisei231/protonats/internal/protocol"
	"github.com/reisei231/protonats/internal/subject"
	"github.com/reisei231/protonats/metadata"
	"github.com/reisei231/protonats/middleware"
)

// Publisher publishes to one subject, or to subjects built from the event.
// Generated publishers wrap it. It is safe for concurrent use.
type Publisher struct {
	nc       *nats.Conn
	subject  string
	template *subject.Template // nil for a literal subject
	chain    []middleware.Publisher
}

// PublisherOption configures a Publisher.
type PublisherOption func(*Publisher)

// WithPublisherMiddleware appends publisher middleware.
func WithPublisherMiddleware(m ...middleware.Publisher) PublisherOption {
	return func(p *Publisher) { p.chain = append(p.chain, m...) }
}

// NewPublisher is called by generated code.
//
// subj may refer to fields of the event, as in "orders.{tenant_id}.created".
func NewPublisher(nc *nats.Conn, subj string, opts ...PublisherOption) *Publisher {
	p := &Publisher{nc: nc, subject: subj}
	if subject.IsTemplate(subj) {
		p.template, _ = subject.ParseTemplate(subj) // when invalid, Publish refuses the literal
	}
	for _, o := range opts {
		o(p)
	}
	return p
}

// subjectFor returns the subject Publish uses for m.
func (p *Publisher) subjectFor(m proto.Message) (string, error) {
	if p.template == nil {
		return p.subject, nil
	}
	return p.template.Expand(m)
}

// PublishOption changes one Publish call.
type PublishOption func(nats.Header)

// WithHeader adds a header. Names starting with "Nats-" and "Protonats-" are
// reserved.
func WithHeader(key, value string) PublishOption {
	return func(h nats.Header) { h.Add(key, value) }
}

// Publish hands m over to the connection. A nil error does not mean that
// anybody received the event.
func (p *Publisher) Publish(ctx context.Context, m proto.Message, opts ...PublishOption) error {
	h := nats.Header{}
	for _, o := range opts {
		o(h)
	}
	subj, err := p.subjectFor(m)
	if err != nil {
		return fmt.Errorf("protonats: publish to %s: %w", p.subject, err)
	}
	err = middleware.ChainPublisher(p.chain, p.publish)(ctx, &middleware.Publication{Subject: subj, Template: p.subject, Message: m, Header: h})
	if err != nil {
		return fmt.Errorf("protonats: publish to %s: %w", p.subject, err)
	}
	return nil
}

func (p *Publisher) publish(ctx context.Context, pub *middleware.Publication) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := subject.ValidateLiteral(pub.Subject); err != nil {
		return err
	}
	h, err := protocol.UserHeader(pub.Header)
	if err != nil {
		return err
	}
	if err := protocol.EventHeader(ctx, h, metadata.NewID(), pub.Message); err != nil {
		return err
	}
	body, err := proto.Marshal(pub.Message)
	if err != nil {
		return fmt.Errorf("encode event: %w", err)
	}
	return p.nc.PublishMsg(&nats.Msg{Subject: pub.Subject, Header: h, Data: body})
}

// SubscriptionDescriptor describes a Core consumer as declared in protobuf.
type SubscriptionDescriptor struct {
	// Service and Method are empty for handlers registered for a message type.
	Service string
	Method  string
	// MessageType is the full protobuf name of the event.
	MessageType string
	// Subject may contain wildcards.
	Subject  string
	Settings config.Consumer
}

// SubscriptionConfig is the effective configuration of a Core consumer.
type SubscriptionConfig struct {
	// QueueGroup is empty when every replica receives every event.
	QueueGroup  string
	Concurrency int
}

// Effective applies the library defaults to s and validates the result. The
// code generator and the runtime share this function.
func (d SubscriptionDescriptor) Effective(s config.Consumer) (SubscriptionConfig, error) {
	c := SubscriptionConfig{
		QueueGroup:  config.Or(s.QueueGroup, d.Service),
		Concurrency: config.Or(s.Concurrency, config.DefaultCoreConcurrency),
	}
	errs := []error{subject.Validate(d.Subject), subject.ValidateQueue(c.QueueGroup)}
	if c.Concurrency < 1 {
		errs = append(errs, errors.New("concurrency must be at least 1"))
	}
	if s.AckWait != nil || s.MaxDeliver != nil || s.MaxAckPending != nil || s.Backoff != nil ||
		s.BatchSize != nil || s.PullTimeout != nil || s.MaxProcessingAttempts != nil ||
		s.InProgressInterval != nil || s.RedeliveryInitialDelay != nil || s.RedeliveryMaxDelay != nil {
		errs = append(errs, errors.New("a Core consumer accepts only queue_group and concurrency; the other settings need JetStream"))
	}
	return c, errors.Join(errs...)
}

// Subscription connects a descriptor with a handler.
type Subscription struct {
	Descriptor SubscriptionDescriptor
	newMessage func() proto.Message
	handle     func(context.Context, proto.Message) error
}

// SubscribeOption changes the descriptor of a handler registered for a message
// type.
type SubscribeOption func(*SubscriptionDescriptor)

// WithSubject replaces the subject. It may contain wildcards.
func WithSubject(s string) SubscribeOption {
	return func(d *SubscriptionDescriptor) { d.Subject = s }
}

// WithQueueGroup lets subscribers with the same group share events. Without it
// every subscriber receives every event.
func WithQueueGroup(name string) SubscribeOption {
	return func(d *SubscriptionDescriptor) { d.Settings.QueueGroup = &name }
}

// WithConcurrency limits running handlers. With the default of 1 events are
// processed in order.
func WithConcurrency(n int) SubscribeOption {
	return func(d *SubscriptionDescriptor) { d.Settings.Concurrency = &n }
}

// NewSubscription is called by generated code.
func NewSubscription[T proto.Message](d SubscriptionDescriptor, newMessage func() T, handle func(context.Context, T) error, opts ...SubscribeOption) Subscription {
	for _, o := range opts {
		o(&d)
	}
	return Subscription{
		Descriptor: d,
		newMessage: func() proto.Message { return newMessage() },
		handle: func(ctx context.Context, m proto.Message) error {
			t, ok := m.(T)
			if !ok {
				return fmt.Errorf("middleware replaced the message with %T", m)
			}
			return handle(ctx, t)
		},
	}
}

// Registrar accepts subscriptions. *Subscriber and *protonats.App implement it.
type Registrar interface {
	RegisterSubscription(Subscription)
}
