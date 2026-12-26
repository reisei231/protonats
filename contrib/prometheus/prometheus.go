// Package prometheus measures Protonats calls and events.
//
// All labels come from contracts: service, method, message, stream and durable
// names, and status codes. Subjects, IDs and metadata are never used, so the
// number of series is bounded.
package prometheus

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/protobuf/proto"

	"github.com/reisei231/protonats/middleware"
	"github.com/reisei231/protonats/status"
)

// Metrics creates measuring middleware.
type Metrics struct {
	served, called           *prometheus.HistogramVec
	serving                  *prometheus.GaugeVec
	streamSent, streamGot    *prometheus.CounterVec
	published, handled       *prometheus.HistogramVec
	streamServed, streamRead *prometheus.CounterVec
}

// Option configures New.
type Option func(*options)

type options struct{ buckets []float64 }

// WithBuckets replaces the histogram buckets, in seconds. The default is
// prometheus.DefBuckets.
func WithBuckets(b ...float64) Option { return func(o *options) { o.buckets = b } }

// New registers the metrics with r, or with the default registry when r is nil.
// Call it once per registry.
func New(r prometheus.Registerer, opts ...Option) (*Metrics, error) {
	if r == nil {
		r = prometheus.DefaultRegisterer
	}
	o := options{buckets: prometheus.DefBuckets}
	for _, f := range opts {
		f(&o)
	}
	rpc := []string{"service", "method", "code"}
	seconds := func(name, help string, labels ...string) *prometheus.HistogramVec {
		return prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: "protonats", Name: name, Help: help, Buckets: o.buckets}, labels)
	}
	total := func(name, help string, labels ...string) *prometheus.CounterVec {
		return prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: "protonats", Name: name, Help: help}, labels)
	}
	m := &Metrics{
		served:       seconds("rpc_server_duration_seconds", "Duration of handled unary calls.", rpc...),
		called:       seconds("rpc_client_duration_seconds", "Duration of unary calls including retries.", rpc...),
		serving:      prometheus.NewGaugeVec(prometheus.GaugeOpts{Namespace: "protonats", Name: "rpc_server_active", Help: "Calls and streams being handled."}, rpc[:2]),
		streamServed: total("stream_server_total", "Ended server streams.", rpc...),
		streamRead:   total("stream_client_total", "Ended client streams.", rpc...),
		streamSent:   total("stream_server_messages_total", "Messages sent on streams.", rpc[:2]...),
		streamGot:    total("stream_client_messages_total", "Messages received from streams.", rpc[:2]...),
		published:    seconds("event_publish_duration_seconds", "Duration of publishing an event.", "message", "result"),
		handled:      seconds("event_handle_duration_seconds", "Duration of handling one delivery.", "message", "service", "method", "stream", "durable", "result"),
	}
	for _, c := range []prometheus.Collector{m.served, m.called, m.serving, m.streamServed, m.streamRead, m.streamSent, m.streamGot, m.published, m.handled} {
		if err := r.Register(c); err != nil {
			return nil, fmt.Errorf("protonats/prometheus: %w", err)
		}
	}
	return m, nil
}

func result(err error) string {
	if err != nil {
		return "error"
	}
	return "ok"
}

func since(t time.Time) float64 { return time.Since(t).Seconds() }

// UnaryServer measures handled calls.
func (m *Metrics) UnaryServer() middleware.UnaryServer {
	return func(ctx context.Context, i middleware.RPCInfo, req proto.Message, next middleware.UnaryHandler) (_ proto.Message, err error) {
		start, active := time.Now(), m.serving.WithLabelValues(i.Service, i.Method)
		active.Inc()
		finished := false
		defer func() {
			active.Dec()
			code := status.CodeOf(err)
			if !finished { // a panic, which the runtime turns into this code
				code = status.Internal
			}
			m.served.WithLabelValues(i.Service, i.Method, code.String()).Observe(since(start))
		}()
		resp, err := next(ctx, req)
		finished = true
		return resp, err
	}
}

// UnaryClient measures outgoing calls.
func (m *Metrics) UnaryClient() middleware.UnaryClient {
	return func(ctx context.Context, i middleware.RPCInfo, req proto.Message, next middleware.UnaryHandler) (proto.Message, error) {
		start := time.Now()
		resp, err := next(ctx, req)
		m.called.WithLabelValues(i.Service, i.Method, status.CodeOf(err).String()).Observe(since(start))
		return resp, err
	}
}

// StreamServer measures served streams.
func (m *Metrics) StreamServer() middleware.StreamServer {
	return func(ctx context.Context, i middleware.RPCInfo, req proto.Message, s middleware.ServerStream, next middleware.StreamHandler) (err error) {
		active := m.serving.WithLabelValues(i.Service, i.Method)
		active.Inc()
		finished := false
		defer func() {
			active.Dec()
			code := status.CodeOf(err)
			if !finished {
				code = status.Internal
			}
			m.streamServed.WithLabelValues(i.Service, i.Method, code.String()).Inc()
		}()
		err = next(ctx, req, serverStream{s, m.streamSent.WithLabelValues(i.Service, i.Method)})
		finished = true
		return err
	}
}

type serverStream struct {
	middleware.ServerStream
	sent prometheus.Counter
}

func (s serverStream) Send(m proto.Message) error {
	err := s.ServerStream.Send(m)
	if err == nil {
		s.sent.Inc()
	}
	return err
}

// StreamClient measures received streams.
func (m *Metrics) StreamClient() middleware.StreamClient {
	return func(ctx context.Context, i middleware.RPCInfo, req proto.Message, next middleware.StreamOpener) (middleware.ClientStream, error) {
		done := func(err error) {
			m.streamRead.WithLabelValues(i.Service, i.Method, status.CodeOf(err).String()).Inc()
		}
		s, err := next(ctx, req)
		if err != nil {
			done(err)
			return nil, err
		}
		return &clientStream{ClientStream: s, got: m.streamGot.WithLabelValues(i.Service, i.Method), done: done}, nil
	}
}

type clientStream struct {
	middleware.ClientStream
	got  prometheus.Counter
	once sync.Once
	done func(error)
}

func (s *clientStream) Recv(m proto.Message) error {
	err := s.ClientStream.Recv(m)
	switch {
	case err == nil:
		s.got.Inc()
	case errors.Is(err, io.EOF):
		s.once.Do(func() { s.done(nil) })
	default:
		s.once.Do(func() { s.done(err) })
	}
	return err
}

func (s *clientStream) Close() {
	s.ClientStream.Close()
	s.once.Do(func() { s.done(status.ErrCanceled) })
}

func messageName(m proto.Message) string { return string(m.ProtoReflect().Descriptor().FullName()) }

// Publisher measures published events.
func (m *Metrics) Publisher() middleware.Publisher {
	return func(ctx context.Context, p *middleware.Publication, next middleware.PublishHandler) error {
		start, msg := time.Now(), messageName(p.Message)
		err := next(ctx, p)
		m.published.WithLabelValues(msg, result(err)).Observe(since(start))
		return err
	}
}

// Consumer measures handled deliveries. A redelivered event counts again.
func (m *Metrics) Consumer() middleware.Consumer {
	return func(ctx context.Context, d *middleware.Delivery, next middleware.ConsumeHandler) (err error) {
		start, finished := time.Now(), false
		msg := messageName(d.Message)
		defer func() {
			r := result(err)
			if !finished {
				r = "error"
			}
			m.handled.WithLabelValues(msg, d.Service, d.Method, d.Stream, d.Durable, r).Observe(since(start))
		}()
		err = next(ctx, d)
		finished = true
		return err
	}
}
