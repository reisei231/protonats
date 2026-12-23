package jetstream

import (
	"errors"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// ErrSettled is returned when a message is acknowledged for the second time.
var ErrSettled = errors.New("protonats: message is already settled")

// ErrNotSettled is reported when a manual handler returns without a decision.
// The broker redelivers the message after ack_wait.
var ErrNotSettled = errors.New("protonats: handler returned without settling the message")

// Message is the broker side of an event in a manual handler. Exactly one of
// Ack, Nak, NakWithDelay and Term takes effect. It must not be used after the
// handler has returned.
type Message struct {
	msg     jetstream.Msg
	meta    *jetstream.MsgMetadata
	settled atomic.Bool
}

func (m *Message) settle(f func() error) error {
	if !m.settled.CompareAndSwap(false, true) {
		return ErrSettled
	}
	return f()
}

// Ack confirms processing.
func (m *Message) Ack() error { return m.settle(m.msg.Ack) }

// Nak asks for redelivery now.
func (m *Message) Nak() error { return m.settle(m.msg.Nak) }

// NakWithDelay asks for redelivery after d.
func (m *Message) NakWithDelay(d time.Duration) error {
	if d <= 0 {
		return m.Nak()
	}
	return m.settle(func() error { return m.msg.NakWithDelay(d) })
}

// Term gives the message up: the broker does not deliver it again.
func (m *Message) Term() error { return m.settle(m.msg.Term) }

// InProgress restarts the ack_wait timer.
func (m *Message) InProgress() error {
	if m.settled.Load() {
		return ErrSettled
	}
	return m.msg.InProgress()
}

// Subject returns the subject the event was published to.
func (m *Message) Subject() string { return m.msg.Subject() }

// Headers returns the raw headers. Do not modify them.
func (m *Message) Headers() nats.Header { return m.msg.Headers() }

// NumDelivered is 1 for the first delivery.
func (m *Message) NumDelivered() uint64 { return m.meta.NumDelivered }

// StreamSequence identifies the message in its stream.
func (m *Message) StreamSequence() uint64 { return m.meta.Sequence.Stream }

// ConsumerSequence counts deliveries of the consumer.
func (m *Message) ConsumerSequence() uint64 { return m.meta.Sequence.Consumer }

// Timestamp is when the stream stored the message.
func (m *Message) Timestamp() time.Time { return m.meta.Timestamp }
