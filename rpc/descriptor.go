// Package rpc implements unary and server streaming RPC over NATS Core.
//
// Generated code supplies the types; this package supplies deadlines, retries,
// error mapping, load limits and the lifecycle. It works with any *nats.Conn
// and never closes it.
package rpc

import (
	"context"
	"errors"
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/reisei231/protonats/config"
	"github.com/reisei231/protonats/internal/subject"
	"github.com/reisei231/protonats/middleware"
)

// ServiceDescriptor describes a service as declared in protobuf.
type ServiceDescriptor struct {
	// Name is the full protobuf name.
	Name     string
	Settings config.Service
	Methods  []MethodDescriptor
}

// MethodDescriptor describes a method as declared in protobuf. Settings
// contains only values that were set explicitly.
type MethodDescriptor struct {
	Service    string
	Name       string
	Subject    string
	Idempotent bool
	// ServerStreaming is true for methods that return a stream.
	ServerStreaming bool
	Settings        config.Method
}

// Method connects a descriptor with an implementation.
type Method struct {
	Descriptor MethodDescriptor
	newRequest func() proto.Message
	handle     middleware.UnaryHandler
	stream     middleware.StreamHandler // set instead of handle for streams
}

// NewMethod is called by generated code.
func NewMethod[Req, Resp proto.Message](d MethodDescriptor, newRequest func() Req, handle func(context.Context, Req) (Resp, error)) Method {
	return Method{
		Descriptor: d,
		newRequest: func() proto.Message { return newRequest() },
		handle: func(ctx context.Context, m proto.Message) (proto.Message, error) {
			req, ok := m.(Req)
			if !ok {
				return nil, fmt.Errorf("middleware replaced the request with %T", m)
			}
			resp, err := handle(ctx, req)
			if err != nil {
				return nil, err
			}
			return resp, nil
		},
	}
}

// NewServerStreamMethod is called by generated code.
func NewServerStreamMethod[Req, Resp proto.Message](d MethodDescriptor, newRequest func() Req, handle func(context.Context, Req, *ServerStream[Resp]) error) Method {
	return Method{
		Descriptor: d,
		newRequest: func() proto.Message { return newRequest() },
		stream: func(ctx context.Context, m proto.Message, s middleware.ServerStream) error {
			req, ok := m.(Req)
			if !ok {
				return fmt.Errorf("middleware replaced the request with %T", m)
			}
			return handle(ctx, req, &ServerStream[Resp]{s})
		},
	}
}

// Service is a set of implemented methods.
type Service struct {
	Descriptor ServiceDescriptor
	Methods    []Method
}

// Registrar accepts service implementations. *Server and *protonats.App
// implement it.
type Registrar interface {
	RegisterService(Service)
}

// MethodConfig is the effective configuration of a method.
type MethodConfig struct {
	QueueGroup     string
	Timeout        time.Duration
	MaxAttempts    int
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
	AttemptTimeout time.Duration

	// Server streaming only.
	StreamWindow int
	IdleTimeout  time.Duration
}

// Effective applies the library defaults to s and validates the result. The
// code generator and the runtime share this function.
func (d MethodDescriptor) Effective(s config.Method) (MethodConfig, error) {
	c := MethodConfig{
		QueueGroup:     config.Or(s.QueueGroup, d.Service),
		Timeout:        config.Or(s.Timeout, config.DefaultRPCTimeout),
		MaxAttempts:    config.Or(s.MaxAttempts, config.DefaultMaxAttempts),
		InitialBackoff: config.Or(s.InitialBackoff, config.DefaultInitialBackoff),
		AttemptTimeout: config.Or(s.AttemptTimeout, 0),
	}
	errs := []error{subject.ValidateLiteral(d.Subject), subject.ValidateQueue(c.QueueGroup)}
	if d.ServerStreaming {
		c = MethodConfig{
			QueueGroup:   c.QueueGroup,
			Timeout:      config.Or(s.Timeout, 0),
			StreamWindow: config.Or(s.StreamWindow, config.DefaultStreamWindow),
			IdleTimeout:  config.Or(s.IdleTimeout, config.DefaultIdleTimeout),
		}
		if s.MaxAttempts != nil || s.InitialBackoff != nil || s.MaxBackoff != nil || s.AttemptTimeout != nil {
			errs = append(errs, errors.New("retry settings apply to unary methods only"))
		}
		if c.QueueGroup == "" {
			errs = append(errs, errors.New("a server streaming method needs a queue_group, so that one replica answers"))
		}
		return c, errors.Join(append(errs, c.validateStream())...)
	}
	if s.StreamWindow != nil || s.IdleTimeout != nil {
		errs = append(errs, errors.New("stream_window and idle_timeout apply to server streaming methods only"))
	}
	c.MaxBackoff = config.Or(s.MaxBackoff, max(c.InitialBackoff, config.DefaultMaxBackoff))
	return c, errors.Join(append(errs, c.validate(d.Idempotent))...)
}

func (c MethodConfig) validateStream() error {
	switch {
	case c.Timeout < 0:
		return errors.New("timeout must not be negative")
	case c.StreamWindow < 1 || c.StreamWindow > maxStreamWindow:
		return fmt.Errorf("stream_window must be between 1 and %d", maxStreamWindow)
	case c.IdleTimeout < minIdleTimeout || c.IdleTimeout > maxIdleTimeout:
		return fmt.Errorf("idle_timeout must be between %s and %s", minIdleTimeout, maxIdleTimeout)
	}
	return nil
}

// resolve combines the declaration with the configuration sources.
func (d MethodDescriptor) resolve(r *config.Resolver) (MethodConfig, error) {
	get := r.Method
	if d.ServerStreaming {
		get = r.StreamMethod
	}
	s, err := get(d.Service, d.Name, d.Settings)
	if err != nil {
		return MethodConfig{}, err
	}
	return d.Effective(s)
}

func (c MethodConfig) validate(idempotent bool) error {
	switch {
	case c.Timeout <= 0:
		return errors.New("timeout must be positive")
	case c.MaxAttempts < 1:
		return errors.New("max_attempts must be at least 1")
	case c.MaxAttempts > 1 && !idempotent:
		return errors.New("max_attempts above 1 requires idempotent: true")
	case c.InitialBackoff <= 0:
		return errors.New("initial_backoff must be positive")
	case c.MaxBackoff < c.InitialBackoff:
		return errors.New("max_backoff must not be less than initial_backoff")
	case c.AttemptTimeout < 0:
		return errors.New("attempt_timeout must not be negative")
	}
	return nil
}
