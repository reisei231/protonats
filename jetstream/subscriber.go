package jetstream

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/reisei231/protonats/config"
	"github.com/reisei231/protonats/middleware"
	"github.com/reisei231/protonats/topology"
)

// Subscriber runs registered consumers. It uses resources that already exist;
// create them with topology.Reconcile and the result of Plan, or use
// protonats.App.
type Subscriber struct {
	js       jetstream.JetStream
	resolver *config.Resolver
	chain    []middleware.Consumer
	onError  middleware.ErrorHandler
	store    DecisionStore
	bucket   topology.BucketSpec
	reason   func(error) string

	mu        sync.Mutex
	consumers []Consumer
	state     int // 0 new, 1 started, 2 stopped

	running atomic.Pointer[[]*worker] // for Healthy, readable during Stop

	stopFetch context.CancelFunc
	cancel    context.CancelFunc
	fetchers  sync.WaitGroup
	handlers  sync.WaitGroup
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

// WithErrorHandler receives handler, broker and dead-letter errors. The default
// is middleware.LogErrors.
func WithErrorHandler(h middleware.ErrorHandler) SubscriberOption {
	return func(s *Subscriber) { s.onError = h }
}

// WithDecisionStore replaces the key-value bucket for dead-letter decisions.
func WithDecisionStore(d DecisionStore) SubscriberOption {
	return func(s *Subscriber) { s.store = d }
}

// WithDecisionBucket replaces DefaultDecisionBucket.
func WithDecisionBucket(b topology.BucketSpec) SubscriberOption {
	return func(s *Subscriber) { s.bucket = b }
}

// WithDeadLetterReason controls the error text stored with a dead letter. The
// default is err.Error(), shortened. Use it to remove sensitive data.
func WithDeadLetterReason(f func(error) string) SubscriberOption {
	return func(s *Subscriber) { s.reason = f }
}

// NewSubscriber returns a subscriber that uses js.
func NewSubscriber(js jetstream.JetStream, opts ...SubscriberOption) *Subscriber {
	s := &Subscriber{js: js, onError: middleware.LogErrors, bucket: DefaultDecisionBucket(), reason: error.Error}
	for _, o := range opts {
		o(s)
	}
	return s
}

// RegisterConsumer implements Registrar. It panics after Start.
func (s *Subscriber) RegisterConsumer(c Consumer) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != 0 {
		panic("protonats/jetstream: RegisterConsumer called after Start")
	}
	s.consumers = append(s.consumers, c)
}

// Consumers returns the registered descriptors.
func (s *Subscriber) Consumers() []ConsumerDescriptor {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]ConsumerDescriptor, len(s.consumers))
	for i, c := range s.consumers {
		out[i] = c.Descriptor
	}
	return out
}

// Plan returns the resources needed by the registered consumers, with all
// configuration sources applied. Source and dead-letter streams are external
// unless another plan manages them.
func (s *Subscriber) Plan() (topology.Plan, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	workers, err := s.workers()
	if err != nil {
		return topology.Plan{}, err
	}
	var plans []topology.Plan
	for _, w := range workers {
		p := w.d.plan(w.spec)
		if w.d.DeadLetter != nil && s.store == nil {
			p.Buckets = []topology.BucketSpec{s.bucket}
		}
		plans = append(plans, p)
	}
	return topology.Merge(plans...)
}

func (s *Subscriber) workers() ([]*worker, error) {
	var out []*worker
	for _, c := range s.consumers {
		d := c.Descriptor
		set, err := s.resolver.Consumer(d.Service, d.Method, false, d.Settings)
		if err != nil {
			return nil, err
		}
		spec, cfg, err := d.Effective(set)
		if err != nil {
			return nil, fmt.Errorf("protonats/jetstream: consumer %s: %w", d.name(), err)
		}
		out = append(out, &worker{s: s, c: c, d: d, spec: spec, cfg: cfg})
	}
	return out, nil
}

// Start checks that all consumers exist and begins pulling. ctx limits only the
// startup. After an error nothing is running.
func (s *Subscriber) Start(ctx context.Context) error {
	if _, err := s.Plan(); err != nil { // includes conflicts between consumers
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != 0 {
		return errors.New("protonats/jetstream: subscriber was already started")
	}
	workers, err := s.workers()
	if err != nil {
		return err
	}
	store := s.store
	for _, w := range workers {
		if err := w.open(ctx); err != nil {
			return fmt.Errorf("protonats/jetstream: consumer %s: %w", w.d.name(), err)
		}
		if w.d.DeadLetter != nil && store == nil {
			kv, err := s.js.KeyValue(ctx, s.bucket.Name)
			if err != nil {
				return fmt.Errorf("protonats/jetstream: bucket %s for dead-letter decisions: %w", s.bucket.Name, err)
			}
			store = kvStore{kv}
		}
		w.store = store
	}
	fetchCtx, stopFetch := context.WithCancel(context.WithoutCancel(ctx))
	base, cancel := context.WithCancel(context.WithoutCancel(ctx))
	s.stopFetch, s.cancel = stopFetch, cancel
	for _, w := range workers {
		w.base = base
		s.fetchers.Go(func() { w.run(fetchCtx) })
	}
	s.running.Store(&workers)
	s.state = 1
	return nil
}

// Healthy returns an error for every running consumer whose last pull failed,
// for example because the consumer was deleted on the server.
func (s *Subscriber) Healthy() error {
	workers := s.running.Load()
	if workers == nil {
		return nil
	}
	var errs []error
	for _, w := range *workers {
		if err := w.failed.Load(); err != nil {
			errs = append(errs, fmt.Errorf("protonats/jetstream: consumer %s: %w", w.d.name(), *err))
		}
	}
	return errors.Join(errs...)
}

// Stop stops pulling and waits for running handlers. When ctx ends first,
// handler contexts are canceled and unfinished messages stay unacknowledged, so
// the broker redelivers them. Stop is safe to call repeatedly.
func (s *Subscriber) Stop(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != 1 {
		return nil
	}
	s.state = 2
	defer s.cancel()
	s.stopFetch()
	done := make(chan struct{})
	go func() { s.fetchers.Wait(); s.handlers.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
