// Package otel traces Protonats calls and events with OpenTelemetry.
//
// The W3C trace context travels in the traceparent and tracestate headers, so
// spans of different processes join into one trace. Span names and attributes
// contain method, message and stream names, but never subjects built from
// message fields, IDs or payloads.
package otel

import (
	"context"
	"errors"
	"io"
	"sync"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	"github.com/reisei231/protonats/metadata"
	"github.com/reisei231/protonats/middleware"
	"github.com/reisei231/protonats/status"
)

const scope = "github.com/reisei231/protonats/contrib/otel"

// Tracing creates tracing middleware.
type Tracing struct{ tracer trace.Tracer }

// New returns middleware that creates spans with p, or with the global
// provider when p is nil.
func New(p trace.TracerProvider) *Tracing {
	if p == nil {
		p = otel.GetTracerProvider()
	}
	return &Tracing{tracer: p.Tracer(scope)}
}

var format propagation.TraceContext

// extract makes the sender's span the remote parent.
func extract(ctx context.Context) context.Context {
	c := metadata.CallFrom(ctx)
	return format.Extract(ctx, propagation.MapCarrier{"traceparent": c.TraceParent, "tracestate": c.TraceState})
}

// inject makes the current span the parent of outgoing calls and events.
func inject(ctx context.Context) context.Context {
	m := propagation.MapCarrier{}
	format.Inject(ctx, m)
	if m["traceparent"] == "" {
		return ctx
	}
	return metadata.WithTraceContext(ctx, m["traceparent"], m["tracestate"])
}

func (t *Tracing) start(ctx context.Context, name string, kind trace.SpanKind, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	attrs = append(attrs, attribute.String("messaging.system", "nats"))
	ctx, span := t.tracer.Start(ctx, name, trace.WithSpanKind(kind), trace.WithAttributes(attrs...))
	return inject(ctx), span
}

func rpcAttrs(info middleware.RPCInfo) []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.String("rpc.system", "protonats"),
		attribute.String("rpc.service", info.Service), attribute.String("rpc.method", info.Method),
	}
}

func name(info middleware.RPCInfo) string { return info.Service + "/" + info.Method }

// finish ends span. The error text is left out: only its code is recorded, as
// the text may contain data of the application.
func finish(span trace.Span, err error) {
	code := status.CodeOf(err)
	span.SetAttributes(attribute.Int("rpc.protonats.status_code", int(code)))
	if err != nil {
		span.SetStatus(codes.Error, code.String())
	}
	span.End()
}

// UnaryServer creates a server span for every handled call.
func (t *Tracing) UnaryServer() middleware.UnaryServer {
	return func(ctx context.Context, info middleware.RPCInfo, req proto.Message, next middleware.UnaryHandler) (proto.Message, error) {
		ctx, span := t.start(extract(ctx), name(info), trace.SpanKindServer, rpcAttrs(info)...)
		resp, err := next(ctx, req)
		finish(span, err)
		return resp, err
	}
}

// UnaryClient creates a client span around all attempts of a call.
func (t *Tracing) UnaryClient() middleware.UnaryClient {
	return func(ctx context.Context, info middleware.RPCInfo, req proto.Message, next middleware.UnaryHandler) (proto.Message, error) {
		ctx, span := t.start(ctx, name(info), trace.SpanKindClient, rpcAttrs(info)...)
		resp, err := next(ctx, req)
		finish(span, err)
		return resp, err
	}
}

// StreamServer creates a server span that lasts as long as the stream.
func (t *Tracing) StreamServer() middleware.StreamServer {
	return func(ctx context.Context, info middleware.RPCInfo, req proto.Message, s middleware.ServerStream, next middleware.StreamHandler) error {
		ctx, span := t.start(extract(ctx), name(info), trace.SpanKindServer, rpcAttrs(info)...)
		err := next(ctx, req, s)
		finish(span, err)
		return err
	}
}

// StreamClient creates a client span that lasts until the stream is read to the
// end or closed.
func (t *Tracing) StreamClient() middleware.StreamClient {
	return func(ctx context.Context, info middleware.RPCInfo, req proto.Message, next middleware.StreamOpener) (middleware.ClientStream, error) {
		ctx, span := t.start(ctx, name(info), trace.SpanKindClient, rpcAttrs(info)...)
		s, err := next(ctx, req)
		if err != nil {
			finish(span, err)
			return nil, err
		}
		return &clientStream{ClientStream: s, span: span}, nil
	}
}

type clientStream struct {
	middleware.ClientStream
	once sync.Once
	span trace.Span
}

func (s *clientStream) Recv(m proto.Message) error {
	err := s.ClientStream.Recv(m)
	if err != nil {
		s.once.Do(func() {
			if errors.Is(err, io.EOF) {
				finish(s.span, nil)
			} else {
				finish(s.span, err)
			}
		})
	}
	return err
}

func (s *clientStream) Close() {
	s.ClientStream.Close()
	s.once.Do(func() { finish(s.span, nil) })
}

func messageName(m proto.Message) string { return string(m.ProtoReflect().Descriptor().FullName()) }

// Publisher creates a producer span for every published event.
func (t *Tracing) Publisher() middleware.Publisher {
	return func(ctx context.Context, p *middleware.Publication, next middleware.PublishHandler) error {
		msg := messageName(p.Message)
		ctx, span := t.start(ctx, "publish "+msg, trace.SpanKindProducer,
			attribute.String("messaging.operation.type", "send"),
			attribute.String("messaging.destination.template", p.Template), attribute.String("protonats.message", msg))
		err := next(ctx, p)
		if err != nil {
			span.SetStatus(codes.Error, "publish failed")
		}
		span.End()
		return err
	}
}

// Consumer creates a consumer span for every delivery. It continues the trace
// of the publisher.
func (t *Tracing) Consumer() middleware.Consumer {
	return func(ctx context.Context, d *middleware.Delivery, next middleware.ConsumeHandler) error {
		msg := messageName(d.Message)
		attrs := []attribute.KeyValue{attribute.String("messaging.operation.type", "process"), attribute.String("protonats.message", msg)}
		if d.Service != "" {
			attrs = append(attrs, attribute.String("protonats.service", d.Service), attribute.String("protonats.method", d.Method))
		}
		if d.Stream != "" {
			attrs = append(attrs, attribute.String("protonats.stream", d.Stream),
				attribute.String("messaging.consumer.group.name", d.Durable), attribute.Int64("protonats.delivery", int64(d.NumDelivered)))
		}
		ctx, span := t.start(extract(ctx), "process "+msg, trace.SpanKindConsumer, attrs...)
		err := next(ctx, d)
		if err != nil {
			span.SetStatus(codes.Error, "handler failed")
		}
		span.End()
		return err
	}
}
