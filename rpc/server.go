package rpc

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/reisei231/protonats/config"
	"github.com/reisei231/protonats/internal/natsutil"
	"github.com/reisei231/protonats/internal/protocol"
	"github.com/reisei231/protonats/metadata"
	"github.com/reisei231/protonats/middleware"
	"github.com/reisei231/protonats/status"
)

// Server serves registered services over an existing connection.
//
// At most Concurrency handlers run at once and at most QueueSize requests wait;
// further requests are answered with ResourceExhausted immediately. A service
// may have a lower limit of its own.
type Server struct {
	nc       *nats.Conn
	resolver *config.Resolver
	opts     config.Server
	chain    []middleware.UnaryServer
	streamed []middleware.StreamServer
	onError  middleware.ErrorHandler

	mu       sync.Mutex
	services []Service
	state    int // 0 new, 1 started, 2 stopped

	subs       natsutil.Subs
	maxTimeout *time.Duration
	base       context.Context
	cancel     context.CancelFunc
	wg         sync.WaitGroup

	streams streamSet
}

// ServerOption configures a Server.
type ServerOption func(*Server)

// WithConcurrency limits the number of running handlers.
func WithConcurrency(n int) ServerOption {
	return func(s *Server) { s.opts.Concurrency = &n }
}

// WithQueueSize limits the number of waiting requests. The default equals the
// concurrency.
func WithQueueSize(n int) ServerOption {
	return func(s *Server) { s.opts.QueueSize = &n }
}

// WithMaxTimeout caps the time budget requested by clients.
func WithMaxTimeout(d time.Duration) ServerOption {
	return func(s *Server) { s.opts.MaxTimeout = &d }
}

// WithMaxStreams limits open server streams. Further ones are refused with
// ResourceExhausted. Streams do not count towards the concurrency.
func WithMaxStreams(n int) ServerOption {
	return func(s *Server) { s.opts.MaxStreams = &n }
}

// WithStreamServerMiddleware appends middleware for server streaming methods.
// Panic recovery is always installed around the chain.
func WithStreamServerMiddleware(m ...middleware.StreamServer) ServerOption {
	return func(s *Server) { s.streamed = append(s.streamed, m...) }
}

// WithServerMiddleware appends middleware for unary methods. Panic recovery is always
// installed around the chain.
func WithServerMiddleware(m ...middleware.UnaryServer) ServerOption {
	return func(s *Server) { s.chain = append(s.chain, m...) }
}

// WithServerConfig adds YAML, ENV and code settings. The With options above
// override them.
func WithServerConfig(r *config.Resolver) ServerOption {
	return func(s *Server) { s.resolver = r }
}

// WithErrorHandler receives internal errors and recovered panics. Clients see
// only a generic message. The default is middleware.LogErrors.
func WithErrorHandler(h middleware.ErrorHandler) ServerOption {
	return func(s *Server) { s.onError = h }
}

// NewServer returns a server that uses nc. The caller keeps ownership of nc.
func NewServer(nc *nats.Conn, opts ...ServerOption) *Server {
	s := &Server{nc: nc, onError: middleware.LogErrors}
	for _, o := range opts {
		o(s)
	}
	return s
}

// RegisterService implements Registrar. It panics after Start.
func (s *Server) RegisterService(svc Service) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != 0 {
		panic("protonats/rpc: RegisterService called after Start")
	}
	s.services = append(s.services, svc)
}

// Services returns the descriptors of the registered services.
func (s *Server) Services() []ServiceDescriptor {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]ServiceDescriptor, len(s.services))
	for i, svc := range s.services {
		out[i] = svc.Descriptor
	}
	return out
}

// limiter bounds running and waiting requests. A nil limiter has no limits.
type limiter struct {
	admitted chan struct{} // running + waiting
	running  chan struct{}
}

func newLimiter(concurrency, queue int) (*limiter, error) {
	if concurrency < 1 {
		return nil, errors.New("concurrency must be at least 1")
	}
	if queue < 0 {
		return nil, errors.New("queue_size must not be negative")
	}
	return &limiter{make(chan struct{}, concurrency+queue), make(chan struct{}, concurrency)}, nil
}

func (l *limiter) admit() bool {
	if l == nil {
		return true
	}
	select {
	case l.admitted <- struct{}{}:
		return true
	default:
		return false
	}
}

func (l *limiter) leave() {
	if l != nil {
		<-l.admitted
	}
}

func (l *limiter) acquire(ctx context.Context) error {
	if l == nil {
		return ctx.Err()
	}
	select {
	case l.running <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (l *limiter) release() {
	if l != nil {
		<-l.running
	}
}

type endpoint struct {
	Method
	cfg    MethodConfig
	info   middleware.RPCInfo
	call   middleware.UnaryHandler
	open   middleware.StreamHandler
	limits [2]*limiter // service, server
}

// Start subscribes to all methods and returns when the NATS server has
// registered the subscriptions. ctx limits only the startup. After an error no
// subscriptions remain.
func (s *Server) Start(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != 0 {
		return errors.New("protonats/rpc: server was already started")
	}
	endpoints, err := s.endpoints()
	if err != nil {
		return fmt.Errorf("protonats/rpc: %w", err)
	}
	s.base, s.cancel = context.WithCancel(context.WithoutCancel(ctx))
	if slices.ContainsFunc(endpoints, func(e *endpoint) bool { return e.stream != nil }) {
		err = s.streams.listen(s.nc)
	}
	for _, e := range endpoints {
		if err != nil {
			break
		}
		if err = s.subs.Add(s.nc, e.info.Subject, e.cfg.QueueGroup, func(m *nats.Msg) { s.receive(e, m) }); err != nil {
			err = fmt.Errorf("subscribe to %s: %w", e.info.Subject, err)
			break
		}
	}
	if err == nil {
		err = natsutil.Flush(ctx, s.nc)
	}
	if err != nil {
		s.streams.close()
		s.subs.Unsubscribe()
		s.subs = natsutil.Subs{}
		s.cancel()
		return fmt.Errorf("protonats/rpc: start: %w", err)
	}
	s.state = 1
	return nil
}

func (s *Server) endpoints() ([]*endpoint, error) {
	g, err := s.resolver.Global()
	if err != nil {
		return nil, err
	}
	first := func(a, b *int) *int {
		if a != nil {
			return a
		}
		return b
	}
	concurrency := config.Or(first(s.opts.Concurrency, g.Server.Concurrency), config.DefaultServerConcurrency)
	queue := first(s.opts.QueueSize, g.Server.QueueSize)
	s.maxTimeout = s.opts.MaxTimeout
	if s.maxTimeout == nil {
		s.maxTimeout = g.Server.MaxTimeout
	}
	if s.maxTimeout != nil && *s.maxTimeout <= 0 {
		return nil, errors.New("max_timeout must be positive")
	}
	global, err := newLimiter(concurrency, config.Or(queue, concurrency))
	if err != nil {
		return nil, fmt.Errorf("server: %w", err)
	}
	s.streams.init(config.Or(first(s.opts.MaxStreams, g.Server.MaxStreams), config.DefaultMaxStreams))
	if s.streams.limit < 1 {
		return nil, errors.New("max_streams must be at least 1")
	}
	var out []*endpoint
	owner := map[string]string{}
	for _, svc := range s.services {
		name := svc.Descriptor.Name
		set, err := s.resolver.Service(name, svc.Descriptor.Settings)
		if err != nil {
			return nil, err
		}
		var own *limiter
		if set.Concurrency != nil {
			if own, err = newLimiter(*set.Concurrency, config.Or(queue, *set.Concurrency)); err != nil {
				return nil, fmt.Errorf("%s: %w", name, err)
			}
		}
		for _, m := range svc.Methods {
			d := m.Descriptor
			full := name + "/" + d.Name
			cfg, err := d.resolve(s.resolver)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", full, err)
			}
			if other, dup := owner[d.Subject]; dup {
				return nil, fmt.Errorf("%s and %s both use subject %s", other, full, d.Subject)
			}
			owner[d.Subject] = full
			info := middleware.RPCInfo{Service: name, Method: d.Name, Subject: d.Subject}
			e := &endpoint{Method: m, cfg: cfg, info: info, limits: [2]*limiter{own, global}}
			if m.stream != nil {
				chain := append([]middleware.StreamServer{middleware.RecoverStreamServer()}, s.streamed...)
				e.open = middleware.ChainStreamServer(info, chain, m.stream)
			} else {
				chain := append([]middleware.UnaryServer{middleware.RecoverServer()}, s.chain...)
				e.call = middleware.ChainUnary(info, chain, m.handle)
			}
			out = append(out, e)
		}
	}
	return out, nil
}

// receive runs on the subscription goroutine and must not block.
func (s *Server) receive(e *endpoint, m *nats.Msg) {
	if m.Reply == "" {
		s.report(s.base, e, errors.New("request without a reply subject was dropped"))
		return
	}
	received := time.Now()
	if opening := m.Header.Get(protocol.HeaderStream) != ""; opening || e.stream != nil {
		s.receiveStream(e, m, received, opening)
		return
	}
	if !e.limits[0].admit() {
		s.reject(e, m)
		return
	}
	if !e.limits[1].admit() {
		e.limits[0].leave()
		s.reject(e, m)
		return
	}
	s.wg.Go(func() {
		defer e.limits[0].leave()
		defer e.limits[1].leave()
		s.serve(e, m, received)
	})
}

func (s *Server) reject(e *endpoint, m *nats.Msg) {
	s.refuse(e, m, status.New(status.ResourceExhausted, "server is overloaded"))
}

// refuse answers a request without running its handler.
func (s *Server) refuse(e *endpoint, m *nats.Msg, err *status.Error) {
	id := ""
	if ctx, err := protocol.ReadContext(s.base, m.Header); err == nil {
		id = metadata.CallFrom(ctx).RequestID
	}
	s.respond(s.base, e, m, protocol.ErrorResponse(id, err))
}

// accept reads the headers of a request, or answers it with an error.
func (s *Server) accept(e *endpoint, m *nats.Msg) (_ context.Context, budget time.Duration, ok bool) {
	ctx, err := protocol.ReadContext(s.base, m.Header)
	if err == nil {
		budget, err = protocol.ReadTimeout(m.Header)
	}
	if err != nil {
		code := status.InvalidArgument
		if errors.Is(err, protocol.ErrVersion) {
			code = status.Unimplemented
		}
		s.respond(ctx, e, m, protocol.ErrorResponse(metadata.CallFrom(ctx).RequestID, status.New(code, err.Error())))
		return nil, 0, false
	}
	return ctx, budget, true
}

func (s *Server) serve(e *endpoint, m *nats.Msg, received time.Time) {
	ctx, budget, ok := s.accept(e, m)
	if !ok {
		return
	}
	id := metadata.CallFrom(ctx).RequestID
	if budget == 0 {
		budget = e.cfg.Timeout
	}
	// Without an explicit cap, a method declared with a long timeout keeps it.
	budget = min(budget, config.Or(s.maxTimeout, max(config.DefaultMaxTimeout, e.cfg.Timeout)))
	ctx, cancel := context.WithDeadline(ctx, received.Add(budget))
	defer cancel()

	body, err := s.invoke(ctx, e, m.Data)
	if err != nil {
		s.respond(ctx, e, m, protocol.ErrorResponse(id, s.public(ctx, e, err)))
		return
	}
	s.respond(ctx, e, m, protocol.SuccessResponse(id, body))
}

// public reports an internal error and returns what the client may see.
func (s *Server) public(ctx context.Context, e *endpoint, err error) *status.Error {
	pub := status.Public(err)
	switch pub.Code() {
	case status.Internal, status.Unknown, status.DataLoss:
		s.report(ctx, e, err)
	}
	return pub
}

func (s *Server) invoke(ctx context.Context, e *endpoint, data []byte) ([]byte, error) {
	for _, l := range e.limits {
		if err := l.acquire(ctx); err != nil {
			return nil, err
		}
		defer l.release()
	}
	req := e.newRequest()
	if err := proto.Unmarshal(data, req); err != nil {
		return nil, status.Wrap(status.InvalidArgument, err, "cannot decode the request as "+string(req.ProtoReflect().Descriptor().FullName()))
	}
	resp, err := e.call(ctx, req)
	if err != nil {
		return nil, err
	}
	if resp == nil || !resp.ProtoReflect().IsValid() {
		return nil, errors.New("handler returned neither a response nor an error")
	}
	body, err := proto.Marshal(resp)
	if err != nil {
		return nil, fmt.Errorf("encode response: %w", err)
	}
	if limit := s.nc.MaxPayload(); limit > 0 && int64(len(body)+512) > limit {
		return nil, status.New(status.ResourceExhausted, "response is larger than the server's max_payload")
	}
	return body, nil
}

func (s *Server) respond(ctx context.Context, e *endpoint, m, resp *nats.Msg) {
	err := m.RespondMsg(resp)
	if errors.Is(err, nats.ErrMaxPayload) { // oversized error details
		resp.Data = nil
		err = m.RespondMsg(resp)
	}
	if err != nil {
		s.report(ctx, e, fmt.Errorf("send response: %w", err))
	}
}

func (s *Server) report(ctx context.Context, e *endpoint, err error) {
	s.onError(ctx, &middleware.HandlerError{Service: e.info.Service, Method: e.info.Method, Subject: e.info.Subject, Err: err})
}

// Stop stops accepting requests and waits for accepted ones, including open
// streams, whose handlers can watch ServerStream.Draining. When ctx ends first,
// open streams end with Unavailable, handler contexts are canceled and ctx.Err
// is returned without waiting for handlers that ignore cancellation. Stop is
// safe to call repeatedly.
func (s *Server) Stop(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != 1 {
		return nil
	}
	s.state = 2
	defer s.cancel()
	defer s.streams.close()
	s.streams.drain()
	if err := s.subs.Drain(ctx); err != nil {
		return err
	}
	if err := natsutil.Wait(ctx, &s.wg); err != nil {
		return err
	}
	if s.nc.IsConnected() {
		return natsutil.Flush(ctx, s.nc) // let the last responses out
	}
	return nil
}
