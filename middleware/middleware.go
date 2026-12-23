// Package middleware defines the four interception points of Protonats: RPC
// client, RPC server, publisher and consumer.
//
// The first middleware of a chain is the outermost one. Middleware is the place
// for logging, validation, metrics, tracing and idempotency checks; the
// package itself ships only recovery, which the runtimes always install.
package middleware

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/reisei231/protonats/status"
)

// RPCInfo describes the called method.
type RPCInfo struct {
	// Service is the full protobuf name, for example users.v1.UserService.
	Service string
	Method  string
	Subject string
}

// UnaryHandler processes one call.
type UnaryHandler func(ctx context.Context, req proto.Message) (proto.Message, error)

// UnaryServer intercepts a call on the server, after decoding.
type UnaryServer func(ctx context.Context, info RPCInfo, req proto.Message, next UnaryHandler) (proto.Message, error)

// UnaryClient intercepts a call on the client. It runs once per call, around
// all retry attempts.
type UnaryClient func(ctx context.Context, info RPCInfo, req proto.Message, next UnaryHandler) (proto.Message, error)

// Publication is an event about to be published.
type Publication struct {
	Subject string
	Message proto.Message
	// Header holds user headers. Middleware may modify it.
	Header nats.Header
}

// PublishHandler publishes one event.
type PublishHandler func(ctx context.Context, p *Publication) error

// Publisher intercepts publishing, before encoding.
type Publisher func(ctx context.Context, p *Publication, next PublishHandler) error

// Delivery is a received event.
type Delivery struct {
	// Service and Method name the handler; both are empty for handlers that
	// were registered for a message type.
	Service string
	Method  string

	Subject string
	Header  nats.Header
	Message proto.Message

	// The remaining fields are set for JetStream only.
	Stream           string
	Durable          string
	StreamSequence   uint64
	ConsumerSequence uint64
	// NumDelivered is 1 for the first delivery.
	NumDelivered uint64
	Timestamp    time.Time
}

// ConsumeHandler processes one event.
type ConsumeHandler func(ctx context.Context, d *Delivery) error

// Consumer intercepts event processing, after decoding.
type Consumer func(ctx context.Context, d *Delivery, next ConsumeHandler) error

type deliveryKey struct{}

// WithDelivery returns a context that carries d.
func WithDelivery(ctx context.Context, d *Delivery) context.Context {
	return context.WithValue(ctx, deliveryKey{}, d)
}

// DeliveryFrom returns the event being processed, for its subject, headers and
// broker metadata.
func DeliveryFrom(ctx context.Context) (*Delivery, bool) {
	d, ok := ctx.Value(deliveryKey{}).(*Delivery)
	return d, ok
}

// ChainUnary combines server or client middleware with the final handler.
func ChainUnary[M ~func(context.Context, RPCInfo, proto.Message, UnaryHandler) (proto.Message, error)](info RPCInfo, chain []M, final UnaryHandler) UnaryHandler {
	h := final
	for i := len(chain) - 1; i >= 0; i-- {
		m, next := chain[i], h
		h = func(ctx context.Context, req proto.Message) (proto.Message, error) {
			return m(ctx, info, req, next)
		}
	}
	return h
}

// ChainPublisher combines publisher middleware with the final handler.
func ChainPublisher(chain []Publisher, final PublishHandler) PublishHandler {
	h := final
	for i := len(chain) - 1; i >= 0; i-- {
		m, next := chain[i], h
		h = func(ctx context.Context, p *Publication) error { return m(ctx, p, next) }
	}
	return h
}

// ChainConsumer combines consumer middleware with the final handler.
func ChainConsumer(chain []Consumer, final ConsumeHandler) ConsumeHandler {
	h := final
	for i := len(chain) - 1; i >= 0; i-- {
		m, next := chain[i], h
		h = func(ctx context.Context, d *Delivery) error { return m(ctx, d, next) }
	}
	return h
}

// PanicError is a recovered panic. It is reported to the error handler and
// never sent to a peer.
type PanicError struct {
	Value any
	Stack []byte
}

// Error implements error. The stack is available in the Stack field.
func (e *PanicError) Error() string { return fmt.Sprintf("panic: %v", e.Value) }

// RecoverServer turns a handler panic into an Internal error.
func RecoverServer() UnaryServer {
	return func(ctx context.Context, _ RPCInfo, req proto.Message, next UnaryHandler) (resp proto.Message, err error) {
		defer func() {
			if v := recover(); v != nil {
				resp, err = nil, status.Wrap(status.Internal, &PanicError{Value: v, Stack: debug.Stack()}, "internal error")
			}
		}()
		return next(ctx, req)
	}
}

// RecoverConsumer turns a handler panic into an ordinary handler error.
func RecoverConsumer() Consumer {
	return func(ctx context.Context, d *Delivery, next ConsumeHandler) (err error) {
		defer func() {
			if v := recover(); v != nil {
				err = &PanicError{Value: v, Stack: debug.Stack()}
			}
		}()
		return next(ctx, d)
	}
}

// ErrorHandler receives errors that have no caller to return to: failed event
// handlers, internal RPC errors, connection trouble. It may be called
// concurrently and must not block.
type ErrorHandler func(ctx context.Context, err error)

// HandlerError says where an error reported to an ErrorHandler comes from.
type HandlerError struct {
	Service string
	Method  string
	Subject string
	Err     error
}

// Error implements error.
func (e *HandlerError) Error() string {
	name := e.Subject
	if e.Service != "" {
		name = e.Service + "/" + e.Method
	}
	return "protonats: " + name + ": " + e.Err.Error()
}

// Unwrap returns the reported error.
func (e *HandlerError) Unwrap() error { return e.Err }

// LogErrors is the default ErrorHandler. It writes to slog.Default and never
// logs payloads.
func LogErrors(ctx context.Context, err error) {
	slog.ErrorContext(ctx, err.Error())
}
