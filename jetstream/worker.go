package jetstream

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/reisei231/protonats/internal/protocol"
	"github.com/reisei231/protonats/middleware"
	"github.com/reisei231/protonats/topology"
)

// Dead-letter reasons, stored in the Protonats-Dlq-Reason header.
const (
	ReasonDeadLetter  = "dead_letter"  // the handler returned DeadLetter
	ReasonMaxAttempts = "max_attempts" // processing attempts are exhausted
	ReasonUndecodable = "undecodable"  // the event cannot be decoded
)

// settleTimeout limits one broker operation that ends a delivery.
const settleTimeout = 5 * time.Second

type worker struct {
	s     *Subscriber
	c     Consumer
	d     ConsumerDescriptor
	spec  topology.ConsumerSpec
	cfg   WorkerConfig
	store DecisionStore

	cons   jetstream.Consumer
	broker jetstream.ConsumerConfig // as configured on the server
	base   context.Context          // canceled by a forced stop
	failed atomic.Pointer[error]    // the last pull failed
}

func (w *worker) open(ctx context.Context) error {
	cons, err := w.s.js.Consumer(ctx, w.d.Stream, w.d.Durable)
	if err != nil {
		return err
	}
	w.cons, w.broker = cons, cons.CachedInfo().Config
	// The server may run an older or a hand-made configuration.
	switch {
	case w.broker.AckPolicy != jetstream.AckExplicitPolicy:
		return errors.New("the server-side consumer does not use explicit acks")
	case w.d.DeadLetter != nil && w.broker.MaxDeliver != -1:
		return fmt.Errorf("dead_letter requires max_deliver -1, the server has %d", w.broker.MaxDeliver)
	case w.cfg.InProgressInterval >= ackWait(w.broker, 1):
		return fmt.Errorf("in_progress_interval %s is not shorter than the server's ack_wait %s", w.cfg.InProgressInterval, ackWait(w.broker, 1))
	}
	return nil
}

func (w *worker) report(ctx context.Context, subject string, err error) {
	w.s.onError(ctx, w.d.wrap(subject, err))
}

// run pulls no more messages than there are free handlers, so that a message
// never waits locally while its ack_wait is running.
func (w *worker) run(ctx context.Context) {
	slots := make(chan struct{}, w.cfg.Concurrency)
	failures := 0
	for {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			return
		}
		n := 1
	reserve:
		for n < w.cfg.BatchSize {
			select {
			case slots <- struct{}{}:
				n++
			default:
				break reserve
			}
		}
		used, err := w.pull(ctx, n, slots)
		for ; used < n; used++ {
			<-slots
		}
		if ctx.Err() != nil {
			return
		}
		if err == nil {
			failures = 0
			w.failed.Store(nil)
			continue
		}
		w.failed.Store(&err)
		w.report(ctx, "", fmt.Errorf("pull: %w", err))
		failures++
		select {
		case <-time.After(schedule(100*time.Millisecond, 10*time.Second, uint64(failures))):
		case <-ctx.Done():
			return
		}
	}
}

func (w *worker) pull(ctx context.Context, n int, slots <-chan struct{}) (used int, _ error) {
	pullCtx, cancel := context.WithTimeout(ctx, w.cfg.PullTimeout)
	defer cancel()
	batch, err := w.cons.Fetch(n, jetstream.FetchContext(pullCtx))
	if err != nil {
		return 0, err
	}
	for m := range batch.Messages() {
		used++
		w.s.handlers.Go(func() {
			defer func() { <-slots }()
			w.process(m)
		})
	}
	if err := batch.Error(); err != nil && pullCtx.Err() == nil {
		return used, err
	}
	return used, nil
}

// schedule returns initial*2^(n-1), at most limit.
func schedule(initial, limit time.Duration, n uint64) time.Duration {
	d := initial
	for i := uint64(1); i < n && d < limit; i++ {
		d *= 2
	}
	return min(d, limit)
}

func (w *worker) delay(n uint64) time.Duration {
	return schedule(w.cfg.RedeliveryInitialDelay, w.cfg.RedeliveryMaxDelay, n)
}

func (w *worker) process(raw jetstream.Msg) {
	meta, err := raw.Metadata()
	if err != nil {
		w.report(w.base, raw.Subject(), fmt.Errorf("read message metadata: %w", err))
		return
	}
	m := &Message{msg: raw, meta: meta}
	n := meta.NumDelivered
	if w.d.DeadLetter != nil && n > 1 {
		ctx, cancel := context.WithTimeout(w.base, settleTimeout)
		saved, err := w.store.Load(ctx, messageKey(w.d.Stream, w.d.Durable, meta))
		cancel()
		if err != nil {
			// The handler may already have given the message up: do not run it.
			w.report(w.base, raw.Subject(), fmt.Errorf("load dead-letter decision: %w", err))
			w.nak(m, w.delay(n))
			return
		}
		if saved != nil {
			w.deadLetter(m, *saved, true)
			return
		}
	}
	if limit := w.cfg.MaxProcessingAttempts; limit > 0 && n > uint64(limit) {
		// The previous attempts ended without a result, for example in a crash.
		w.giveUp(m, ReasonMaxAttempts, errors.New("processing attempts were interrupted"))
		return
	}

	ctx, err := protocol.ReadContext(w.base, raw.Headers())
	if err == nil {
		err = protocol.CheckMessageType(raw.Headers(), w.d.MessageType)
	}
	event := w.c.newMessage()
	if err == nil {
		if err = proto.Unmarshal(raw.Data(), event); err != nil {
			err = fmt.Errorf("decode %s: %w", w.d.MessageType, err)
		}
	}
	if err != nil {
		w.report(ctx, raw.Subject(), err)
		w.giveUp(m, ReasonUndecodable, err)
		return
	}
	err = w.handle(ctx, m, event)
	if w.d.Manual {
		if err != nil {
			w.report(ctx, raw.Subject(), err)
		}
		if !m.settled.Load() {
			w.report(ctx, raw.Subject(), ErrNotSettled)
		}
		return
	}
	w.settle(ctx, m, err)
}

func (w *worker) handle(ctx context.Context, m *Message, event proto.Message) error {
	if w.cfg.InProgressInterval > 0 {
		stop := w.heartbeat(m)
		defer stop()
	} else {
		// After ack_wait the message goes to somebody else. Leave some time to
		// settle it before that.
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, ackWait(w.broker, m.meta.NumDelivered)/10*9)
		defer cancel()
	}
	d := &middleware.Delivery{
		Service: w.d.Service, Method: w.d.Method,
		Subject: m.Subject(), Header: m.Headers(), Message: event,
		Stream: w.d.Stream, Durable: w.d.Durable,
		StreamSequence: m.StreamSequence(), ConsumerSequence: m.ConsumerSequence(),
		NumDelivered: m.NumDelivered(), Timestamp: m.Timestamp(),
	}
	chain := append([]middleware.Consumer{middleware.RecoverConsumer()}, w.s.chain...)
	return middleware.ChainConsumer(chain, func(ctx context.Context, d *middleware.Delivery) error {
		return w.c.handle(ctx, d.Message, m)
	})(middleware.WithDelivery(ctx, d), d)
}

// heartbeat extends ack_wait until stop is called. stop returns after the last
// heartbeat, so none can follow the acknowledgement.
func (w *worker) heartbeat(m *Message) (stop func()) {
	quit, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		t := time.NewTicker(w.cfg.InProgressInterval)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				if err := m.InProgress(); errors.Is(err, ErrSettled) {
					return
				}
			case <-quit:
				return
			}
		}
	}()
	return func() { close(quit); <-done }
}

// settle applies the result of an automatic handler.
func (w *worker) settle(ctx context.Context, m *Message, err error) {
	if err == nil {
		if err := m.Ack(); err != nil {
			w.report(ctx, m.Subject(), fmt.Errorf("ack: %w", err))
		}
		return
	}
	if w.base.Err() != nil {
		return // forced stop: the broker redelivers after ack_wait
	}
	var (
		retry      *retryError
		reject     *rejectError
		deadLetter *deadLetterError
	)
	switch {
	case errors.As(err, &reject):
		w.report(ctx, m.Subject(), err)
		w.term(m, "rejected")
		return
	case errors.As(err, &deadLetter) && w.d.DeadLetter != nil:
		w.report(ctx, m.Subject(), err)
		w.giveUp(m, ReasonDeadLetter, deadLetter.err)
		return
	}
	n := m.NumDelivered()
	if limit := w.cfg.MaxProcessingAttempts; limit > 0 && n >= uint64(limit) {
		w.report(ctx, m.Subject(), fmt.Errorf("attempt %d of %d failed, giving up: %w", n, limit, err))
		w.giveUp(m, ReasonMaxAttempts, err)
		return
	}
	if errors.As(err, &retry) {
		w.nak(m, retry.delay)
		return
	}
	w.report(ctx, m.Subject(), fmt.Errorf("attempt %d failed: %w", n, err))
	w.nak(m, w.delay(n))
}

func (w *worker) nak(m *Message, d time.Duration) {
	if err := m.NakWithDelay(d); err != nil {
		w.report(w.base, m.Subject(), fmt.Errorf("nak: %w", err))
	}
}

func (w *worker) term(m *Message, reason string) {
	if err := m.settle(func() error { return m.msg.TermWithReason(reason) }); err != nil {
		w.report(w.base, m.Subject(), fmt.Errorf("term: %w", err))
	}
}

// giveUp ends processing of a message: it goes to the dead-letter stream, or is
// terminated when there is none.
func (w *worker) giveUp(m *Message, reason string, err error) {
	if w.d.DeadLetter == nil {
		w.term(m, reason)
		return
	}
	w.deadLetter(m, Decision{
		Reason: reason, Error: protocol.Truncate(w.s.reason(err), 1024),
		Deliveries: m.NumDelivered(), Time: time.Now().UTC(),
	}, false)
}

// deadLetter transfers a message: save the decision, store the copy, ack the
// original, forget the decision. Every step may be repeated after a failure.
func (w *worker) deadLetter(m *Message, d Decision, saved bool) {
	key := messageKey(w.d.Stream, w.d.Durable, m.meta)
	step := func(name string, f func(context.Context) error) bool {
		ctx, cancel := context.WithTimeout(w.base, settleTimeout)
		defer cancel()
		err := f(ctx)
		if err != nil {
			w.report(w.base, m.Subject(), fmt.Errorf("dead letter: %s: %w", name, err))
		}
		return err == nil
	}
	if !saved {
		// The transfer goes on without a saved decision. If it fails too, a
		// message below the attempt limit is processed again.
		saved = step("save decision", func(ctx context.Context) error { return w.store.Save(ctx, key, d) })
	}
	if !step("publish", func(ctx context.Context) error { return w.publishDeadLetter(ctx, m, d, key) }) {
		if w.base.Err() == nil {
			w.nak(m, w.delay(m.NumDelivered()))
		}
		return
	}
	// After a crash or a lost ack here the copy is published again with the
	// same message ID.
	if !step("ack", func(ctx context.Context) error {
		return m.settle(func() error { return m.msg.DoubleAck(ctx) })
	}) {
		return
	}
	if saved {
		step("delete decision", func(ctx context.Context) error { return w.store.Delete(ctx, key) })
	}
}

func (w *worker) publishDeadLetter(ctx context.Context, m *Message, d Decision, key string) error {
	h := nats.Header{}
	// Metadata and user headers may hold credentials and are not copied.
	for _, k := range []string{
		protocol.HeaderVersion, protocol.HeaderMessageType, protocol.HeaderRequestID,
		protocol.HeaderCorrelationID, protocol.HeaderTraceParent, protocol.HeaderTraceState,
	} {
		if v := m.Headers().Get(k); v != "" {
			h.Set(k, v)
		}
	}
	h.Set(protocol.HeaderDLQStream, w.d.Stream)
	h.Set(protocol.HeaderDLQSubject, m.Subject())
	h.Set(protocol.HeaderDLQDurable, w.d.Durable)
	h.Set(protocol.HeaderDLQSequence, strconv.FormatUint(m.StreamSequence(), 10))
	h.Set(protocol.HeaderDLQReason, d.Reason)
	h.Set(protocol.HeaderDLQDeliveries, strconv.FormatUint(d.Deliveries, 10))
	h.Set(protocol.HeaderDLQTime, d.Time.Format(time.RFC3339Nano))
	h.Set(protocol.HeaderDLQPublished, m.Timestamp().UTC().Format(time.RFC3339Nano))
	if d.Error != "" {
		h.Set(protocol.HeaderDLQError, protocol.Escape(d.Error))
	}
	t := w.d.DeadLetter
	_, err := w.s.js.PublishMsg(ctx, &nats.Msg{Subject: t.Subject, Header: h, Data: m.msg.Data()},
		jetstream.WithMsgID("dlq-"+key), jetstream.WithExpectStream(t.Stream))
	return err
}
