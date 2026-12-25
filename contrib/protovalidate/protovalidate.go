// Package protovalidate enforces the buf.validate rules of messages.
package protovalidate

import (
	"context"
	"errors"
	"fmt"

	"buf.build/go/protovalidate"
	"google.golang.org/protobuf/proto"

	"github.com/reisei231/protonats/jetstream"
	"github.com/reisei231/protonats/middleware"
	"github.com/reisei231/protonats/status"
)

// Validation creates validating middleware.
type Validation struct{ v protovalidate.Validator }

// New returns middleware that uses v, or a new validator when v is nil.
func New(v protovalidate.Validator) (*Validation, error) {
	if v == nil {
		var err error
		if v, err = protovalidate.New(); err != nil {
			return nil, fmt.Errorf("protonats/protovalidate: %w", err)
		}
	}
	return &Validation{v}, nil
}

// request turns a violation into InvalidArgument with buf.validate.Violations
// as a detail. A rule that cannot be evaluated is an internal error.
func (v *Validation) request(m proto.Message) error {
	err := v.v.Validate(m)
	if err == nil {
		return nil
	}
	var bad *protovalidate.ValidationError
	if !errors.As(err, &bad) {
		return status.Wrap(status.Internal, err, "request validation failed")
	}
	e := status.Wrap(status.InvalidArgument, err, bad.Error())
	if d, derr := e.WithDetails(bad.ToProto()); derr == nil {
		return d
	}
	return e
}

// UnaryServer refuses invalid requests with InvalidArgument.
func (v *Validation) UnaryServer() middleware.UnaryServer {
	return func(ctx context.Context, _ middleware.RPCInfo, req proto.Message, next middleware.UnaryHandler) (proto.Message, error) {
		if err := v.request(req); err != nil {
			return nil, err
		}
		return next(ctx, req)
	}
}

// StreamServer refuses invalid requests with InvalidArgument.
func (v *Validation) StreamServer() middleware.StreamServer {
	return func(ctx context.Context, _ middleware.RPCInfo, req proto.Message, s middleware.ServerStream, next middleware.StreamHandler) error {
		if err := v.request(req); err != nil {
			return err
		}
		return next(ctx, req, s)
	}
}

// UnaryClient refuses invalid requests before they are sent.
func (v *Validation) UnaryClient() middleware.UnaryClient {
	return func(ctx context.Context, _ middleware.RPCInfo, req proto.Message, next middleware.UnaryHandler) (proto.Message, error) {
		if err := v.request(req); err != nil {
			return nil, err
		}
		return next(ctx, req)
	}
}

// Publisher refuses to publish invalid events.
func (v *Validation) Publisher() middleware.Publisher {
	return func(ctx context.Context, p *middleware.Publication, next middleware.PublishHandler) error {
		if err := v.v.Validate(p.Message); err != nil {
			return fmt.Errorf("invalid event: %w", err)
		}
		return next(ctx, p)
	}
}

// Consumer keeps invalid events from the handler. They never become valid, so a
// JetStream event goes to the dead-letter stream at once, or follows the normal
// redelivery when the consumer has none. An event is also redelivered when a
// rule cannot be evaluated.
func (v *Validation) Consumer() middleware.Consumer {
	return func(ctx context.Context, d *middleware.Delivery, next middleware.ConsumeHandler) error {
		if err := v.v.Validate(d.Message); err != nil {
			err = fmt.Errorf("invalid event: %w", err)
			var bad *protovalidate.ValidationError
			if d.Stream != "" && errors.As(err, &bad) {
				return jetstream.DeadLetter(err)
			}
			return err
		}
		return next(ctx, d)
	}
}
