// Package jetstream publishes typed events to JetStream and runs durable pull
// consumers.
//
// Delivery is at-least-once: a handler may see the same event more than once
// and has to tolerate that. The package works with any JetStream context and
// never closes the connection.
package jetstream

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/reisei231/protonats/config"
	"github.com/reisei231/protonats/internal/subject"
	"github.com/reisei231/protonats/middleware"
	"github.com/reisei231/protonats/topology"
)

// DeadLetterTarget is where given-up messages are stored.
type DeadLetterTarget struct {
	Stream  string
	Subject string
}

// ConsumerDescriptor describes a consumer as declared in protobuf. Settings
// contains only values that were set explicitly.
type ConsumerDescriptor struct {
	// Service and Method are empty for handlers registered for a message type.
	Service string
	Method  string
	// MessageType is the full protobuf name of the event.
	MessageType    string
	Stream         string
	Durable        string
	FilterSubjects []string
	DeliverPolicy  *jetstream.DeliverPolicy
	// Manual leaves the acknowledgement to the handler.
	Manual     bool
	DeadLetter *DeadLetterTarget
	Settings   config.Consumer
}

// WorkerConfig is the local, broker-independent part of the configuration.
type WorkerConfig struct {
	Concurrency            int
	BatchSize              int
	PullTimeout            time.Duration
	MaxProcessingAttempts  int // 0 means unlimited
	InProgressInterval     time.Duration
	RedeliveryInitialDelay time.Duration
	RedeliveryMaxDelay     time.Duration
}

// Effective splits s into the broker and the worker part, applies the library
// defaults and validates the result. The code generator and the runtime share
// this function.
func (d ConsumerDescriptor) Effective(s config.Consumer) (topology.ConsumerSpec, WorkerConfig, error) {
	spec := topology.ConsumerSpec{
		Stream: d.Stream, Durable: d.Durable, FilterSubjects: d.FilterSubjects, DeliverPolicy: d.DeliverPolicy,
		AckWait: s.AckWait, MaxDeliver: s.MaxDeliver, MaxAckPending: s.MaxAckPending, Backoff: s.Backoff,
	}
	w := WorkerConfig{
		Concurrency:            config.Or(s.Concurrency, config.DefaultWorkerConcurrency),
		BatchSize:              config.Or(s.BatchSize, config.DefaultBatchSize),
		PullTimeout:            config.Or(s.PullTimeout, config.DefaultPullTimeout),
		MaxProcessingAttempts:  config.Or(s.MaxProcessingAttempts, 0),
		InProgressInterval:     config.Or(s.InProgressInterval, 0),
		RedeliveryInitialDelay: config.Or(s.RedeliveryInitialDelay, config.DefaultRedeliveryDelay),
	}
	w.RedeliveryMaxDelay = config.Or(s.RedeliveryMaxDelay, max(w.RedeliveryInitialDelay, config.DefaultRedeliveryMax))

	var errs []error
	check := func(ok bool, msg string) {
		if !ok {
			errs = append(errs, errors.New(msg))
		}
	}
	check(s.QueueGroup == nil, "queue_group applies to Core consumers only")
	check(w.Concurrency >= 1, "concurrency must be at least 1")
	check(w.BatchSize >= 1, "batch_size must be at least 1")
	check(w.PullTimeout >= 100*time.Millisecond, "pull_timeout must be at least 100ms")
	check(w.MaxProcessingAttempts >= 0, "max_processing_attempts must not be negative")
	check(w.InProgressInterval >= 0, "in_progress_interval must not be negative")
	check(w.RedeliveryInitialDelay > 0, "redelivery initial delay must be positive")
	check(w.RedeliveryMaxDelay >= w.RedeliveryInitialDelay, "redelivery max delay must not be less than the initial delay")
	for i := range max(1, len(s.Backoff)) {
		check(w.InProgressInterval < ackWait(spec.Config(), uint64(i+1)), "in_progress_interval must be shorter than ack_wait and every backoff interval")
	}
	deliver := config.Or(s.MaxDeliver, config.DefaultMaxDeliver)
	check(deliver < 0 || w.MaxProcessingAttempts <= deliver, "max_processing_attempts must not exceed max_deliver")
	if dl := d.DeadLetter; dl != nil {
		errs = append(errs, subject.ValidateName("dead-letter stream", dl.Stream), subject.ValidateLiteral(dl.Subject))
		check(deliver == -1, "dead_letter requires max_deliver: -1, otherwise the broker may stop redelivering before the message is stored")
		check(w.MaxProcessingAttempts > 0, "dead_letter requires a positive max_processing_attempts")
		if dl.Stream == d.Stream {
			back := len(d.FilterSubjects) == 0
			for _, f := range d.FilterSubjects {
				back = back || subject.Overlap(f, dl.Subject)
			}
			check(!back, "dead_letter routes messages back to the same consumer")
		}
		all := -1
		spec.MaxDeliver = &all // declared explicitly, so that drift is detected
	}
	errs = append(errs, spec.Validate())
	return spec, w, errors.Join(errs...)
}

// ackWait returns how long the server waits for the n-th delivery.
func ackWait(c jetstream.ConsumerConfig, n uint64) time.Duration {
	if len(c.BackOff) == 0 {
		return c.AckWait
	}
	return c.BackOff[min(max(n, 1), uint64(len(c.BackOff)))-1]
}

// Plan returns the resources the consumer needs with library defaults and
// protobuf settings only. The source stream and the dead-letter stream are
// external.
func (d ConsumerDescriptor) Plan() topology.Plan {
	spec, _, _ := d.Effective(d.Settings) // generated descriptors are valid
	return d.plan(spec)
}

func (d ConsumerDescriptor) plan(spec topology.ConsumerSpec) topology.Plan {
	p := topology.Plan{
		Consumers: []topology.ConsumerSpec{spec},
		External:  []topology.ExternalStream{{Name: d.Stream, Subjects: d.FilterSubjects}},
	}
	if d.DeadLetter != nil {
		p.External = append(p.External, topology.ExternalStream{Name: d.DeadLetter.Stream, Subjects: []string{d.DeadLetter.Subject}})
	}
	return p
}

// Consumer connects a descriptor with a handler.
type Consumer struct {
	Descriptor ConsumerDescriptor
	newMessage func() proto.Message
	handle     func(context.Context, proto.Message, *Message) error
}

// ConsumerOption changes the descriptor of a handler registered for a message
// type.
type ConsumerOption func(*ConsumerDescriptor)

// WithSettings replaces the broker and worker settings.
func WithSettings(s config.Consumer) ConsumerOption {
	return func(d *ConsumerDescriptor) { d.Settings = s }
}

// WithFilter replaces the filter subjects.
func WithFilter(subjects ...string) ConsumerOption {
	return func(d *ConsumerDescriptor) { d.FilterSubjects = subjects }
}

// WithDeliverPolicy says where a new durable consumer starts.
func WithDeliverPolicy(p jetstream.DeliverPolicy) ConsumerOption {
	return func(d *ConsumerDescriptor) { d.DeliverPolicy = &p }
}

// WithDeadLetter enables the dead-letter stream. It requires a positive
// MaxProcessingAttempts in the settings.
func WithDeadLetter(stream, subject string) ConsumerOption {
	return func(d *ConsumerDescriptor) { d.DeadLetter = &DeadLetterTarget{stream, subject} }
}

// NewConsumer is called by generated code for handlers with automatic
// acknowledgement.
func NewConsumer[T proto.Message](d ConsumerDescriptor, newMessage func() T, handle func(context.Context, T) error, opts ...ConsumerOption) Consumer {
	return newConsumer(d, newMessage, func(ctx context.Context, m T, _ *Message) error { return handle(ctx, m) }, opts)
}

// NewManualConsumer is called by generated code for handlers that settle
// messages themselves.
func NewManualConsumer[T proto.Message](d ConsumerDescriptor, newMessage func() T, handle func(context.Context, T, *Message) error, opts ...ConsumerOption) Consumer {
	d.Manual = true
	return newConsumer(d, newMessage, handle, opts)
}

func newConsumer[T proto.Message](d ConsumerDescriptor, newMessage func() T, handle func(context.Context, T, *Message) error, opts []ConsumerOption) Consumer {
	for _, o := range opts {
		o(&d)
	}
	return Consumer{
		Descriptor: d,
		newMessage: func() proto.Message { return newMessage() },
		handle: func(ctx context.Context, m proto.Message, raw *Message) error {
			t, ok := m.(T)
			if !ok {
				return fmt.Errorf("middleware replaced the message with %T", m)
			}
			return handle(ctx, t, raw)
		},
	}
}

// Registrar accepts consumers. *Subscriber and *protonats.App implement it.
type Registrar interface {
	RegisterConsumer(Consumer)
}

func (d ConsumerDescriptor) name() string { return d.Stream + "/" + d.Durable }

func (d ConsumerDescriptor) wrap(subject string, err error) error {
	if subject == "" {
		subject = d.name()
	}
	return &middleware.HandlerError{Service: d.Service, Method: d.Method, Subject: subject, Err: err}
}
