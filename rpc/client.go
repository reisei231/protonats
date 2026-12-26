package rpc

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strconv"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/reisei231/protonats/config"
	"github.com/reisei231/protonats/internal/protocol"
	"github.com/reisei231/protonats/metadata"
	"github.com/reisei231/protonats/middleware"
	"github.com/reisei231/protonats/status"
)

// Caller performs calls for generated clients. *Client implements it.
type Caller interface {
	// DeclareService tells which service the caller is used for.
	DeclareService(ServiceDescriptor)
	// Call sends req and decodes the response into resp.
	Call(ctx context.Context, m MethodDescriptor, req, resp proto.Message, opts ...CallOption) error
	// Stream sends req and returns the stream of responses.
	Stream(ctx context.Context, m MethodDescriptor, req proto.Message, opts ...CallOption) (middleware.ClientStream, error)
}

// Client calls methods over an existing connection. It is safe for concurrent
// use.
type Client struct {
	nc       *nats.Conn
	resolver *config.Resolver
	chain    []middleware.UnaryClient
	streams  []middleware.StreamClient

	mu       sync.Mutex
	services []ServiceDescriptor
	methods  map[string]resolved
}

type resolved struct {
	cfg MethodConfig
	err error
}

// ClientOption configures a Client.
type ClientOption func(*Client)

// WithClientMiddleware appends client middleware.
func WithClientMiddleware(m ...middleware.UnaryClient) ClientOption {
	return func(c *Client) { c.chain = append(c.chain, m...) }
}

// WithStreamClientMiddleware appends middleware for server streaming calls.
func WithStreamClientMiddleware(m ...middleware.StreamClient) ClientOption {
	return func(c *Client) { c.streams = append(c.streams, m...) }
}

// WithClientConfig adds YAML, ENV and code settings.
func WithClientConfig(r *config.Resolver) ClientOption {
	return func(c *Client) { c.resolver = r }
}

// NewClient returns a client that uses nc. The caller keeps ownership of nc.
func NewClient(nc *nats.Conn, opts ...ClientOption) *Client {
	c := &Client{nc: nc, methods: map[string]resolved{}}
	for _, o := range opts {
		o(c)
	}
	return c
}

// CallOption changes one call and has the highest priority.
type CallOption func(*callOptions)

type callOptions struct {
	cfg        MethodConfig
	idempotent bool
	requestID  string
}

// WithTimeout replaces the method timeout. An earlier context deadline still
// applies. For a stream it limits the whole stream.
func WithTimeout(d time.Duration) CallOption {
	return func(o *callOptions) { o.cfg.Timeout = d }
}

// WithMaxAttempts replaces the number of attempts, including the first one.
// Values above 1 require an idempotent method.
func WithMaxAttempts(n int) CallOption {
	return func(o *callOptions) { o.cfg.MaxAttempts = n }
}

// WithIdempotent declares that repeating this particular call is harmless.
func WithIdempotent() CallOption {
	return func(o *callOptions) { o.idempotent = true }
}

// WithRequestID sets the request ID. By default every call gets a random one.
func WithRequestID(id string) CallOption {
	return func(o *callOptions) { o.requestID = id }
}

// DeclareService implements Caller.
func (c *Client) DeclareService(d ServiceDescriptor) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.services = append(c.services, d)
}

// Services returns the services declared by generated clients.
func (c *Client) Services() []ServiceDescriptor {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]ServiceDescriptor(nil), c.services...)
}

func (c *Client) method(d MethodDescriptor) (MethodConfig, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, ok := c.methods[d.Service+"/"+d.Name]
	if !ok {
		r.cfg, r.err = d.resolve(c.resolver)
		c.methods[d.Service+"/"+d.Name] = r
	}
	return r.cfg, r.err
}

// Call implements Caller. Errors are *status.Error values.
//
// When ctx ends, Call stops waiting. The remote handler may still run to
// completion.
func (c *Client) Call(ctx context.Context, d MethodDescriptor, req, resp proto.Message, opts ...CallOption) error {
	cfg, err := c.method(d)
	if err != nil {
		return status.Wrap(status.FailedPrecondition, err, "invalid client configuration")
	}
	o := callOptions{cfg: cfg, idempotent: d.Idempotent, requestID: metadata.NewID()}
	for _, opt := range opts {
		opt(&o)
	}
	if err := o.cfg.validate(o.idempotent); err != nil {
		return status.Wrap(status.InvalidArgument, err, "invalid call options")
	}
	ctx, cancel := context.WithTimeout(ctx, o.cfg.Timeout)
	defer cancel()

	info := middleware.RPCInfo{Service: d.Service, Method: d.Name, Subject: d.Subject}
	out, err := middleware.ChainUnary(info, c.chain, func(ctx context.Context, req proto.Message) (proto.Message, error) {
		return resp, c.send(ctx, d.Subject, &o, req, resp)
	})(ctx, req)
	if err != nil {
		return typed(err)
	}
	if out != nil && out != resp { // middleware answered by itself
		if out.ProtoReflect().Descriptor() != resp.ProtoReflect().Descriptor() {
			return status.Errorf(status.Internal, "client middleware returned %T", out)
		}
		proto.Reset(resp)
		proto.Merge(resp, out)
	}
	return nil
}

func typed(err error) error {
	var se *status.Error
	if errors.As(err, &se) {
		return err
	}
	return status.Wrap(status.CodeOf(err), err, "client middleware failed")
}

func (c *Client) send(ctx context.Context, subject string, o *callOptions, req, resp proto.Message) error {
	body, err := proto.Marshal(req)
	if err != nil {
		return status.Wrap(status.InvalidArgument, err, "cannot encode the request")
	}
	base := nats.Header{}
	if err := protocol.WriteContext(ctx, base, o.requestID); err != nil {
		return status.Wrap(status.InvalidArgument, err, "invalid request headers")
	}
	if size := int64(len(body) + protocol.HeaderSize(base) + 256); size > c.nc.MaxPayload() && c.nc.MaxPayload() > 0 {
		return status.New(status.ResourceExhausted, "request is larger than the server's max_payload")
	}
	for attempt := 1; ; attempt++ {
		retry, err := c.attempt(ctx, subject, attempt, o, base, body, resp)
		if err == nil {
			return nil
		}
		if !retry || attempt >= o.cfg.MaxAttempts {
			return err
		}
		delay := backoff(o.cfg.InitialBackoff, o.cfg.MaxBackoff, attempt)
		if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) <= delay {
			return err // no time left for another attempt
		}
		t := time.NewTimer(delay)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return contextError(ctx)
		}
	}
}

func (c *Client) attempt(ctx context.Context, subject string, n int, o *callOptions, base nats.Header, body []byte, resp proto.Message) (retry bool, _ error) {
	actx := ctx
	if o.cfg.AttemptTimeout > 0 {
		var cancel context.CancelFunc
		actx, cancel = context.WithTimeout(ctx, o.cfg.AttemptTimeout)
		defer cancel()
	}
	if ctx.Err() != nil {
		return false, contextError(ctx)
	}
	h := make(nats.Header, len(base)+2)
	for k, v := range base {
		h[k] = v
	}
	deadline, _ := actx.Deadline() // always set by Call
	h.Set(protocol.HeaderTimeout, protocol.FormatTimeout(time.Until(deadline)))
	h.Set(protocol.HeaderAttempt, strconv.Itoa(n))

	reply, err := c.nc.RequestMsgWithContext(actx, &nats.Msg{Subject: subject, Header: h, Data: body})
	switch {
	case err == nil:
	case ctx.Err() != nil:
		return false, contextError(ctx)
	case actx.Err() != nil:
		return true, status.Wrap(status.DeadlineExceeded, actx.Err(), "attempt timed out")
	case errors.Is(err, nats.ErrNoResponders):
		return true, status.Wrap(status.Unavailable, err, "no server is listening for "+subject)
	case errors.Is(err, nats.ErrMaxPayload):
		return false, status.Wrap(status.ResourceExhausted, err, "request is too large")
	default:
		return true, status.Wrap(status.Unavailable, err, "request could not be sent")
	}
	data, err := protocol.ReadResponse(reply)
	if err != nil {
		code := status.CodeOf(err)
		return code == status.Unavailable || code == status.ResourceExhausted, err
	}
	proto.Reset(resp)
	if err := proto.Unmarshal(data, resp); err != nil {
		return false, status.Wrap(status.DataLoss, err, fmt.Sprintf("cannot decode the response as %s", resp.ProtoReflect().Descriptor().FullName()))
	}
	return false, nil
}

func contextError(ctx context.Context) error {
	if errors.Is(ctx.Err(), context.Canceled) {
		return status.Wrap(status.Canceled, ctx.Err(), "call canceled by the caller")
	}
	return status.Wrap(status.DeadlineExceeded, ctx.Err(), "no response in time")
}

// backoff returns a random delay in [d/2, d], where d doubles with every
// attempt up to limit.
func backoff(initial, limit time.Duration, attempt int) time.Duration {
	d := initial
	for i := 1; i < attempt && d < limit; i++ {
		d *= 2
	}
	d = min(d, limit)
	return d/2 + rand.N(d/2+1)
}
