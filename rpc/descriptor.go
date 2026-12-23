// Package rpc implements unary RPC over NATS Core request/reply.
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

// MethodDescriptor describes a unary method as declared in protobuf. Settings
// contains only values that were set explicitly.
type MethodDescriptor struct {
	Service    string
	Name       string
	Subject    string
	Idempotent bool
	Settings   config.Method
}

// Method connects a descriptor with an implementation.
type Method struct {
	Descriptor MethodDescriptor
	newRequest func() proto.Message
	handle     middleware.UnaryHandler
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
	c.MaxBackoff = config.Or(s.MaxBackoff, max(c.InitialBackoff, config.DefaultMaxBackoff))
	return c, errors.Join(subject.ValidateLiteral(d.Subject), subject.ValidateQueue(c.QueueGroup), c.validate(d.Idempotent))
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
