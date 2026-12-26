// Package protonats runs typed NATS services generated from protobuf.
//
// App owns a connection, applies the registered topology, runs RPC servers and
// event consumers, and shuts them down in order. The rpc, pubsub, jetstream and
// topology packages offer the same parts without App.
package protonats

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	natsjs "github.com/nats-io/nats.go/jetstream"

	"github.com/reisei231/protonats/config"
	"github.com/reisei231/protonats/internal/natsutil"
	"github.com/reisei231/protonats/jetstream"
	"github.com/reisei231/protonats/middleware"
	"github.com/reisei231/protonats/pubsub"
	"github.com/reisei231/protonats/rpc"
	"github.com/reisei231/protonats/topology"
)

// RetryAfter asks for redelivery of the current JetStream event after d.
func RetryAfter(d time.Duration) error { return jetstream.RetryAfter(d) }

// Reject gives the current JetStream event up without a dead letter.
func Reject(err error) error { return jetstream.Reject(err) }

// DeadLetter moves the current JetStream event to the dead-letter stream now.
func DeadLetter(err error) error { return jetstream.DeadLetter(err) }

// App is a process that serves RPC and consumes events. Register everything
// before Start.
type App struct {
	nc       *nats.Conn
	js       natsjs.JetStream
	owned    bool
	onError  middleware.ErrorHandler
	mode     topology.Mode
	unsafe   []string
	shutdown time.Duration
	resolver *config.Resolver

	server *rpc.Server
	client *rpc.Client
	core   *pubsub.Subscriber
	events *jetstream.Subscriber

	phase atomic.Int32 // the state for health checks, readable during Stop

	mu     sync.Mutex
	plans  []topology.Plan
	state  int // 0 new, 1 started, 2 stopped
	closed chan nats.Status
}

type settings struct {
	conn      *nats.Conn
	nats      []nats.Option
	resolver  *config.Resolver
	code      config.Config
	onError   middleware.ErrorHandler
	unsafe    []string
	server    []rpc.ServerOption
	client    []rpc.ClientOption
	consumers []middleware.Consumer
	events    []jetstream.SubscriberOption
	errs      []error
}

// Option configures an App.
type Option func(*settings)

// WithURL sets the NATS server URL. The default is nats.DefaultURL.
func WithURL(u string) Option { return func(s *settings) { s.code.URL = &u } }

// WithConn uses an existing connection. App does not close it.
func WithConn(nc *nats.Conn) Option { return func(s *settings) { s.conn = nc } }

// WithNATSOptions adds options for the connection made by App, for example
// credentials and TLS.
func WithNATSOptions(o ...nats.Option) Option {
	return func(s *settings) { s.nats = append(s.nats, o...) }
}

// WithConfig reads a YAML file. It may be used several times; later files
// override earlier ones.
func WithConfig(path string) Option {
	return func(s *settings) {
		c, err := config.Load(path)
		if err != nil {
			s.errs = append(s.errs, err)
			return
		}
		s.resolver.AddFile(c)
	}
}

// WithEnv reads PROTONATS_* environment variables.
func WithEnv() Option { return func(s *settings) { s.resolver.AddEnv(os.Environ()) } }

// WithOverrides sets configuration values from Go code. They override YAML and
// ENV.
func WithOverrides(c config.Config) Option { return func(s *settings) { s.resolver.AddCode(&c) } }

// WithTopologyMode says how streams and consumers are managed. The default is
// topology.Manual.
func WithTopologyMode(m topology.Mode) Option {
	return func(s *settings) { s.code.Topology.Mode = new(m.String()) }
}

// WithUnsafeTopologyChanges lets Auto apply changes that may lose messages to
// the named resources: "STREAM" or "STREAM/durable".
func WithUnsafeTopologyChanges(names ...string) Option {
	return func(s *settings) { s.unsafe = append(s.unsafe, names...) }
}

// WithShutdownTimeout limits the graceful stop made by Run.
func WithShutdownTimeout(d time.Duration) Option {
	return func(s *settings) { s.code.ShutdownTimeout = &d }
}

// WithErrorHandler receives errors that have no caller to return to. The
// default is middleware.LogErrors.
func WithErrorHandler(h middleware.ErrorHandler) Option {
	return func(s *settings) { s.onError = h }
}

// WithUnaryServerMiddleware appends RPC server middleware.
func WithUnaryServerMiddleware(m ...middleware.UnaryServer) Option {
	return func(s *settings) { s.server = append(s.server, rpc.WithServerMiddleware(m...)) }
}

// WithUnaryClientMiddleware appends middleware to the client returned by
// RPCClient.
func WithUnaryClientMiddleware(m ...middleware.UnaryClient) Option {
	return func(s *settings) { s.client = append(s.client, rpc.WithClientMiddleware(m...)) }
}

// WithStreamServerMiddleware appends middleware for server streaming methods.
func WithStreamServerMiddleware(m ...middleware.StreamServer) Option {
	return func(s *settings) { s.server = append(s.server, rpc.WithStreamServerMiddleware(m...)) }
}

// WithStreamClientMiddleware appends middleware for server streaming calls to
// the client returned by RPCClient.
func WithStreamClientMiddleware(m ...middleware.StreamClient) Option {
	return func(s *settings) { s.client = append(s.client, rpc.WithStreamClientMiddleware(m...)) }
}

// WithConsumerMiddleware appends middleware for Core and JetStream consumers.
func WithConsumerMiddleware(m ...middleware.Consumer) Option {
	return func(s *settings) { s.consumers = append(s.consumers, m...) }
}

// WithJetStreamOptions configures dead-letter handling, for example
// jetstream.WithDecisionStore.
func WithJetStreamOptions(o ...jetstream.SubscriberOption) Option {
	return func(s *settings) { s.events = append(s.events, o...) }
}

// New reads the configuration and connects to NATS. Call Stop to release the
// connection when Run is not used.
func New(opts ...Option) (*App, error) {
	s := settings{resolver: config.NewResolver(), onError: middleware.LogErrors}
	for _, o := range opts {
		o(&s)
	}
	if err := errors.Join(s.errs...); err != nil {
		return nil, fmt.Errorf("protonats: %w", err)
	}
	s.resolver.AddCode(&s.code)
	g, err := s.resolver.Global()
	if err != nil {
		return nil, fmt.Errorf("protonats: %w", err)
	}
	mode, err := topology.ParseMode(config.Or(g.Topology.Mode, topology.Manual.String()))
	if err != nil {
		return nil, fmt.Errorf("protonats: %w", err)
	}
	a := &App{
		nc: s.conn, onError: s.onError, mode: mode, unsafe: s.unsafe, resolver: s.resolver,
		shutdown: config.Or(g.ShutdownTimeout, config.DefaultShutdownTimeout),
	}
	if a.shutdown <= 0 {
		return nil, errors.New("protonats: shutdown_timeout must be positive")
	}
	if a.nc == nil {
		if a.nc, err = connect(config.Or(g.URL, nats.DefaultURL), s); err != nil {
			return nil, err
		}
		a.owned = true
	}
	if a.js, err = natsjs.New(a.nc); err != nil {
		a.close()
		return nil, fmt.Errorf("protonats: %w", err)
	}
	a.server = rpc.NewServer(a.nc, append(s.server, rpc.WithServerConfig(s.resolver), rpc.WithErrorHandler(s.onError))...)
	a.client = rpc.NewClient(a.nc, append(s.client, rpc.WithClientConfig(s.resolver))...)
	a.core = pubsub.NewSubscriber(a.nc, pubsub.WithConfig(s.resolver), pubsub.WithErrorHandler(s.onError), pubsub.WithConsumerMiddleware(s.consumers...))
	a.events = jetstream.NewSubscriber(a.js, append(s.events, jetstream.WithConfig(s.resolver), jetstream.WithErrorHandler(s.onError), jetstream.WithConsumerMiddleware(s.consumers...))...)
	return a, nil
}

// connectError hides credentials that the URL may contain.
type connectError struct {
	text string
	err  error
}

func (e *connectError) Error() string { return e.text }
func (e *connectError) Unwrap() error { return e.err }

func connect(rawURL string, s settings) (*nats.Conn, error) {
	report := func(err error) { s.onError(context.Background(), fmt.Errorf("protonats: connection: %w", err)) }
	opts := append([]nats.Option{
		nats.MaxReconnects(-1),
		nats.ErrorHandler(func(_ *nats.Conn, sub *nats.Subscription, err error) {
			if sub != nil {
				err = fmt.Errorf("subscription %s: %w", sub.Subject, err)
			}
			report(err)
		}),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			if err != nil {
				report(fmt.Errorf("disconnected, reconnecting: %w", err))
			}
		}),
	}, s.nats...)
	nc, err := nats.Connect(rawURL, opts...)
	if err == nil {
		return nc, nil
	}
	return nil, &connectError{text: natsutil.Redact("protonats: connect: "+err.Error(), rawURL), err: err}
}

// Conn returns the connection. Use it for publishers of Core events.
func (a *App) Conn() *nats.Conn { return a.nc }

// JetStream returns the JetStream context. Use it for publishers of JetStream
// events.
func (a *App) JetStream() natsjs.JetStream { return a.js }

// RPCClient returns a client that shares the configuration of the App. Create
// generated clients before Start, so that their service names are known when the
// configuration is checked.
func (a *App) RPCClient() *rpc.Client { return a.client }

// RegisterService implements rpc.Registrar.
func (a *App) RegisterService(s rpc.Service) { a.server.RegisterService(s) }

// RegisterSubscription implements pubsub.Registrar.
func (a *App) RegisterSubscription(s pubsub.Subscription) { a.core.RegisterSubscription(s) }

// RegisterConsumer implements jetstream.Registrar.
func (a *App) RegisterConsumer(c jetstream.Consumer) { a.events.RegisterConsumer(c) }

// RegisterTopology implements topology.Registrar. The application becomes the
// owner of the streams in p.
func (a *App) RegisterTopology(p topology.Plan) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.state != 0 {
		panic("protonats: RegisterTopology called after Start")
	}
	a.plans = append(a.plans, p)
}

// Plan returns the resources of the application with all configuration sources
// applied. It does not use the network.
func (a *App) Plan() (topology.Plan, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.plan()
}

func (a *App) plan() (topology.Plan, error) {
	p, err := a.events.Plan()
	if err != nil {
		return p, err
	}
	return topology.Merge(append([]topology.Plan{p}, a.plans...)...)
}

func (a *App) checkConfig() error {
	known := config.Known{}
	for _, s := range append(a.server.Services(), a.client.Services()...) {
		for _, m := range s.Methods {
			known.AddMethod(s.Name, m.Name)
		}
	}
	for _, d := range a.core.Subscriptions() {
		if d.Service != "" {
			known.AddConsumer(d.Service, d.Method)
		}
	}
	for _, d := range a.events.Consumers() {
		if d.Service != "" {
			known.AddConsumer(d.Service, d.Method)
		}
	}
	return a.resolver.Check(known)
}

// Start checks the configuration, applies the topology and subscribes. It
// returns when the App is ready; ctx limits only the startup. After an error
// nothing is running, but an own connection stays open until Stop.
func (a *App) Start(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.state != 0 {
		return errors.New("protonats: app was already started")
	}
	if err := a.checkConfig(); err != nil {
		return fmt.Errorf("protonats: %w", err)
	}
	plan, err := a.plan()
	if err != nil {
		return fmt.Errorf("protonats: %w", err)
	}
	if err := a.core.Validate(); err != nil {
		return err
	}
	if len(plan.Streams)+len(plan.Consumers) > 0 {
		if _, err := topology.Reconcile(ctx, a.js, plan, a.mode, topology.AllowUnsafe(a.unsafe...)); err != nil {
			return err
		}
	}
	a.closed = a.nc.StatusChanged(nats.CLOSED)
	for _, start := range []func(context.Context) error{a.server.Start, a.core.Start, a.events.Start} {
		if err := start(ctx); err != nil {
			stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			_ = a.stopParts(stopCtx)
			a.state = 2
			a.phase.Store(2)
			return err
		}
	}
	a.state = 1
	a.phase.Store(1)
	return nil
}

// Live returns an error when the connection is closed for good, so that only a
// restart can help. A lost connection that is being restored is not an error.
func (a *App) Live() error {
	if a.nc.IsClosed() {
		return errors.New("protonats: the NATS connection is closed")
	}
	return nil
}

// Ready returns nil while the App is started, not stopping, connected to a
// server that answers, and able to pull events.
func (a *App) Ready(ctx context.Context) error {
	switch a.phase.Load() {
	case 0:
		return errors.New("protonats: the app is not started")
	case 2:
		return errors.New("protonats: the app is stopping")
	}
	if !a.nc.IsConnected() {
		return errors.New("protonats: not connected to NATS")
	}
	if err := natsutil.Flush(ctx, a.nc); err != nil {
		return fmt.Errorf("protonats: NATS does not answer: %w", err)
	}
	return a.events.Healthy()
}

func (a *App) stopParts(ctx context.Context) error {
	parts := []func(context.Context) error{a.events.Stop, a.core.Stop, a.server.Stop}
	errs := make([]error, len(parts))
	var wg sync.WaitGroup
	for i, stop := range parts {
		wg.Go(func() { errs[i] = stop(ctx) })
	}
	wg.Wait()
	return errors.Join(errs...)
}

// Stop stops accepting work, waits for running handlers until ctx ends and
// closes the connection if App opened it. When ctx ends first, handler contexts
// are canceled, unfinished JetStream messages stay unacknowledged, and an error
// is returned. Stop is safe to call repeatedly and without Start.
func (a *App) Stop(ctx context.Context) error {
	a.phase.Store(2)
	a.mu.Lock()
	defer a.mu.Unlock()
	err := a.stopParts(ctx)
	a.state = 2
	if a.closed != nil {
		a.nc.RemoveStatusListener(a.closed)
		a.closed = nil
	}
	if a.owned && err == nil && a.nc.IsConnected() {
		err = natsutil.Flush(ctx, a.nc)
	}
	a.close()
	if err != nil {
		return fmt.Errorf("protonats: stop: %w", err)
	}
	return nil
}

func (a *App) close() {
	if a.owned {
		a.nc.Close()
	}
}

// Run starts the App and blocks until ctx is canceled or the connection is
// closed for good. Then it stops gracefully within the shutdown timeout. A clean
// stop after cancellation returns nil.
func (a *App) Run(ctx context.Context) error {
	err := a.Start(ctx)
	if err == nil {
		a.mu.Lock()
		closed := a.closed
		a.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-closed:
			if ctx.Err() == nil {
				err = errors.New("protonats: the NATS connection was closed")
			}
		}
	} else if ctx.Err() != nil && errors.Is(err, context.Canceled) {
		err = nil // canceled during startup
	}
	stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), a.shutdown)
	defer cancel()
	return errors.Join(err, a.Stop(stopCtx))
}
