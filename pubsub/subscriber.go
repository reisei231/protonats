package pubsub

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/reisei231/protonats/config"
	"github.com/reisei231/protonats/internal/natsutil"
	"github.com/reisei231/protonats/internal/protocol"
	"github.com/reisei231/protonats/middleware"
)

// Subscriber runs registered subscriptions over an existing connection.
//
// When all handlers of a subscription are busy, events wait in the client's
// pending buffer (see WithPendingLimits). When it is full, NATS drops events and
// reports a slow consumer to the connection's error callback.
type Subscriber struct {
	nc       *nats.Conn
	resolver *config.Resolver
	chain    []middleware.Consumer
	onError  middleware.ErrorHandler
	msgs     int
	bytes    int

	mu    sync.Mutex
	list  []Subscription
	state int // 0 new, 1 started, 2 stopped

	subs   natsutil.Subs
	base   context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// SubscriberOption configures a Subscriber.
type SubscriberOption func(*Subscriber)

// WithConsumerMiddleware appends consumer middleware. Panic recovery is always
// installed around the chain.
func WithConsumerMiddleware(m ...middleware.Consumer) SubscriberOption {
	return func(s *Subscriber) { s.chain = append(s.chain, m...) }
}

// WithConfig adds YAML, ENV and code settings.
func WithConfig(r *config.Resolver) SubscriberOption {
	return func(s *Subscriber) { s.resolver = r }
}

// WithErrorHandler receives handler errors: Core NATS cannot redeliver, so this
// is the only trace of a failed event. The default is middleware.LogErrors.
func WithErrorHandler(h middleware.ErrorHandler) SubscriberOption {
	return func(s *Subscriber) { s.onError = h }
}

// WithPendingLimits bounds the events waiting for one subscription. The default
// is 65536 events and 64 MiB.
func WithPendingLimits(messages, bytes int) SubscriberOption {
	return func(s *Subscriber) { s.msgs, s.bytes = messages, bytes }
}

// NewSubscriber returns a subscriber that uses nc. The caller keeps ownership
// of nc.
func NewSubscriber(nc *nats.Conn, opts ...SubscriberOption) *Subscriber {
	s := &Subscriber{nc: nc, onError: middleware.LogErrors, msgs: 65536, bytes: 64 << 20}
	for _, o := range opts {
		o(s)
	}
	return s
}

// RegisterSubscription implements Registrar. It panics after Start.
func (s *Subscriber) RegisterSubscription(sub Subscription) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != 0 {
		panic("protonats/pubsub: RegisterSubscription called after Start")
	}
	s.list = append(s.list, sub)
}

// Subscriptions returns the registered descriptors.
func (s *Subscriber) Subscriptions() []SubscriptionDescriptor {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]SubscriptionDescriptor, len(s.list))
	for i, sub := range s.list {
		out[i] = sub.Descriptor
	}
	return out
}

func (s *Subscriber) resolve() ([]SubscriptionConfig, error) {
	out := make([]SubscriptionConfig, len(s.list))
	for i, sub := range s.list {
		d := sub.Descriptor
		set, err := s.resolver.Consumer(d.Service, d.Method, true, d.Settings)
		if err != nil {
			return nil, err
		}
		if out[i], err = d.Effective(set); err != nil {
			return nil, fmt.Errorf("protonats/pubsub: %s/%s on %s: %w", d.Service, d.Method, d.Subject, err)
		}
	}
	return out, nil
}

// Validate checks the effective configuration without subscribing.
func (s *Subscriber) Validate() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.resolve()
	return err
}

// Start subscribes and returns when the NATS server has registered the
// subscriptions. ctx limits only the startup. After an error no subscriptions
// remain.
func (s *Subscriber) Start(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != 0 {
		return errors.New("protonats/pubsub: subscriber was already started")
	}
	cfgs, err := s.resolve()
	if err != nil {
		return err
	}
	s.base, s.cancel = context.WithCancel(context.WithoutCancel(ctx))
	for i, sub := range s.list {
		slots := make(chan struct{}, cfgs[i].Concurrency)
		call := s.handler(sub)
		if err = s.subs.Add(s.nc, sub.Descriptor.Subject, cfgs[i].QueueGroup, func(m *nats.Msg) {
			select { // waiting here keeps further events in the pending buffer
			case slots <- struct{}{}:
			case <-s.base.Done():
				return
			}
			s.wg.Go(func() {
				defer func() { <-slots }()
				call(m)
			})
		}); err != nil {
			err = fmt.Errorf("subscribe to %s: %w", sub.Descriptor.Subject, err)
			break
		}
		if err = s.subs.Limit(s.msgs, s.bytes); err != nil {
			break
		}
	}
	if err == nil {
		err = natsutil.Flush(ctx, s.nc)
	}
	if err != nil {
		s.subs.Unsubscribe()
		s.subs = natsutil.Subs{}
		s.cancel()
		return fmt.Errorf("protonats/pubsub: start: %w", err)
	}
	s.state = 1
	return nil
}

func (s *Subscriber) handler(sub Subscription) func(*nats.Msg) {
	d := sub.Descriptor
	chain := append([]middleware.Consumer{middleware.RecoverConsumer()}, s.chain...)
	call := middleware.ChainConsumer(chain, func(ctx context.Context, d *middleware.Delivery) error {
		return sub.handle(ctx, d.Message)
	})
	return func(m *nats.Msg) {
		ctx, err := protocol.ReadContext(s.base, m.Header)
		if err == nil {
			err = protocol.CheckMessageType(m.Header, d.MessageType)
		}
		event := sub.newMessage()
		if err == nil {
			if err = proto.Unmarshal(m.Data, event); err != nil {
				err = fmt.Errorf("decode %s: %w", d.MessageType, err)
			}
		}
		if err == nil {
			delivery := &middleware.Delivery{Service: d.Service, Method: d.Method, Subject: m.Subject, Header: m.Header, Message: event}
			err = call(middleware.WithDelivery(ctx, delivery), delivery)
		}
		if err != nil {
			s.onError(ctx, &middleware.HandlerError{Service: d.Service, Method: d.Method, Subject: m.Subject, Err: err})
		}
	}
}

// Stop stops new deliveries and waits for events that have already arrived.
// When ctx ends first, handler contexts are canceled and waiting events are
// dropped. Stop is safe to call repeatedly.
func (s *Subscriber) Stop(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != 1 {
		return nil
	}
	s.state = 2
	defer s.cancel()
	if err := s.subs.Drain(ctx); err != nil {
		return err
	}
	return natsutil.Wait(ctx, &s.wg)
}
