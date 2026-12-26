package integration

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/bufbuild/protocompile"
	promclient "github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/reisei231/protonats/config"
	"github.com/reisei231/protonats/contrib/otel"
	"github.com/reisei231/protonats/contrib/prometheus"
	"github.com/reisei231/protonats/contrib/protovalidate"
	ordersv1 "github.com/reisei231/protonats/examples/orders/gen/orders/v1"
	fixturesv1 "github.com/reisei231/protonats/integration/gen/fixtures/v1"
	"github.com/reisei231/protonats/jetstream"
	"github.com/reisei231/protonats/middleware"
	"github.com/reisei231/protonats/middleware/logging"
	"github.com/reisei231/protonats/rpc"
	"github.com/reisei231/protonats/status"
)

// observer is what the observability packages have in common.
type observer interface {
	UnaryServer() middleware.UnaryServer
	UnaryClient() middleware.UnaryClient
	StreamServer() middleware.StreamServer
	StreamClient() middleware.StreamClient
	Publisher() middleware.Publisher
	Consumer() middleware.Consumer
}

type observed struct {
	fixturesv1.UnimplementedCounterNATSServer
	publish func(context.Context) error
}

func (o observed) Last(ctx context.Context, r *fixturesv1.CountRequest) (*fixturesv1.Number, error) {
	if r.From < 0 {
		return nil, status.New(status.InvalidArgument, "secret-text")
	}
	return &fixturesv1.Number{Value: r.To}, o.publish(ctx)
}

func (o observed) Count(ctx context.Context, r *fixturesv1.CountRequest, s numbers) error {
	return countAll(ctx, r, s)
}

// observe makes a good call that publishes an event, a failed call and a stream
// of three messages, and waits for the event.
func observe(t *testing.T, ctx context.Context, o observer) {
	t.Helper()
	nc := connect(t, startServer(t))
	js := newJS(t, nc)
	got := make(chan struct{}, 1)
	s := consume(t, js, func(context.Context, *ordersv1.OrderCreated) error { got <- struct{}{}; return nil }, config.Consumer{}, false,
		jetstream.WithConsumerMiddleware(o.Consumer()))
	defer stop(t, s)
	p := ordersv1.NewOrderCreatedPublisher(js, jetstream.WithPublisherMiddleware(o.Publisher()))
	server := rpc.NewServer(nc, rpc.WithServerMiddleware(o.UnaryServer()), rpc.WithStreamServerMiddleware(o.StreamServer()))
	fixturesv1.RegisterCounterNATSServer(server, observed{publish: func(ctx context.Context) error {
		_, err := p.Publish(ctx, &ordersv1.OrderCreated{OrderId: "id-4711"})
		return err
	}})
	must(t, server.Start(testCtx(t)))
	defer stop(t, server)
	c := counterClient(nc, rpc.WithClientMiddleware(o.UnaryClient()), rpc.WithStreamClientMiddleware(o.StreamClient()))
	_, err := c.Last(ctx, &fixturesv1.CountRequest{To: 1})
	must(t, err)
	if _, err := c.Last(ctx, &fixturesv1.CountRequest{From: -1}); !errors.Is(err, status.ErrInvalidArgument) {
		t.Fatal(err)
	}
	st, err := c.Count(ctx, &fixturesv1.CountRequest{To: 3})
	must(t, err)
	if n, err := collect(st); err != nil || len(n) != 3 {
		t.Fatal(n, err)
	}
	<-got
}

func TestTracing(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	ctx, root := tp.Tracer("test").Start(testCtx(t), "root")
	observe(t, ctx, otel.New(tp))
	root.End()
	eventually(t, "all spans", func() bool { return len(rec.Ended()) == 9 })
	byID := map[trace.SpanID]sdktrace.ReadOnlySpan{}
	for _, s := range rec.Ended() {
		byID[s.SpanContext().SpanID()] = s
		if s.SpanContext().TraceID() != root.SpanContext().TraceID() {
			t.Errorf("%s belongs to another trace", s.Name())
		}
	}
	chains := map[string]int{}
	for _, s := range rec.Ended() {
		path := []string{}
		for x := s; x != nil; x = byID[x.Parent().SpanID()] {
			path = append(path, x.SpanKind().String())
		}
		chains[strings.Join(path, "<")]++
		for _, a := range s.Attributes() {
			if v := a.Value.String(); strings.Contains(v, "4711") || strings.Contains(v, "secret") {
				t.Errorf("%s has attribute %s=%s", s.Name(), a.Key, v)
			}
		}
		if s.Status().Code == codes.Error && s.Status().Description != "InvalidArgument" {
			t.Errorf("%s: %+v", s.Name(), s.Status())
		}
	}
	if chains["consumer<producer<server<client<internal"] != 1 || chains["server<client<internal"] != 3 || chains["client<internal"] != 3 {
		t.Errorf("unexpected span tree: %v", chains)
	}
}

func TestMetrics(t *testing.T) {
	reg := promclient.NewPedanticRegistry()
	m, err := prometheus.New(reg)
	must(t, err)
	if _, err := prometheus.New(reg); err == nil {
		t.Error("a second registration must fail")
	}
	observe(t, testCtx(t), m)
	const want = `
# HELP protonats_stream_client_messages_total Messages received from streams.
# TYPE protonats_stream_client_messages_total counter
protonats_stream_client_messages_total{method="Count",service="fixtures.v1.Counter"} 3
# HELP protonats_stream_server_messages_total Messages sent on streams.
# TYPE protonats_stream_server_messages_total counter
protonats_stream_server_messages_total{method="Count",service="fixtures.v1.Counter"} 3
# HELP protonats_stream_server_total Ended server streams.
# TYPE protonats_stream_server_total counter
protonats_stream_server_total{code="OK",method="Count",service="fixtures.v1.Counter"} 1
# HELP protonats_rpc_server_active Calls and streams being handled.
# TYPE protonats_rpc_server_active gauge
protonats_rpc_server_active{method="Count",service="fixtures.v1.Counter"} 0
protonats_rpc_server_active{method="Last",service="fixtures.v1.Counter"} 0
`
	var last error
	eventually(t, "metrics of the consumer", func() bool {
		n, err := testutil.GatherAndCount(reg, "protonats_event_handle_duration_seconds")
		last = testutil.GatherAndCompare(reg, strings.NewReader(want), "protonats_stream_client_messages_total", "protonats_stream_server_messages_total", "protonats_stream_server_total", "protonats_rpc_server_active")
		return err == nil && n == 1 && last == nil
	})
	for name, n := range map[string]int{"protonats_rpc_server_duration_seconds": 2, "protonats_rpc_client_duration_seconds": 2, "protonats_event_publish_duration_seconds": 1, "protonats_stream_client_total": 1} {
		if got, err := testutil.GatherAndCount(reg, name); err != nil || got != n {
			t.Errorf("%s has %d series, want %d (%v)", name, got, n, err)
		}
	}
	// A panic is counted too.
	func() {
		defer func() { _ = recover() }()
		_, _ = m.UnaryServer()(testCtx(t), middleware.RPCInfo{Service: "s", Method: "m"}, nil, func(context.Context, proto.Message) (proto.Message, error) { panic("x") })
	}()
	if got, _ := testutil.GatherAndCount(reg, "protonats_rpc_server_duration_seconds"); got != 3 {
		t.Errorf("a panic was not counted: %d", got)
	}
}

type syncBuffer struct {
	errorLog
	b bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

func TestLogging(t *testing.T) {
	var out syncBuffer
	log := slog.New(slog.NewTextHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug}))
	observe(t, testCtx(t), logging.New(log))
	eventually(t, "all records", func() bool { return strings.Count(out.String(), "\n") == 8 })
	s := out.String()
	for what, n := range map[string]int{`msg="rpc served"`: 2, `msg="rpc called"`: 2, `msg="stream served"`: 1, `msg="stream received"`: 1, `msg="event published"`: 1, `msg="event handled"`: 1, "level=WARN": 2, "code=InvalidArgument": 2, "4711": 0} {
		if strings.Count(s, what) != n {
			t.Errorf("%q occurs %d times, want %d:\n%s", what, strings.Count(s, what), n, s)
		}
	}
	out.b.Reset()
	quiet := logging.New(slog.New(slog.NewTextHandler(&out, nil)))
	_, err := quiet.UnaryServer()(testCtx(t), middleware.RPCInfo{}, nil, func(context.Context, proto.Message) (proto.Message, error) { return nil, nil })
	must(t, err)
	if out.String() != "" {
		t.Errorf("a success was logged at Info level: %s", out.String())
	}
}

func TestProtovalidate(t *testing.T) {
	c := protocompile.Compiler{Resolver: protocompile.WithStandardImports(protocompile.CompositeResolver{
		&protocompile.SourceResolver{Accessor: protocompile.SourceAccessorFromMap(map[string]string{"v.proto": `syntax = "proto3"; package v;
import "buf/validate/validate.proto";
message Named { string name = 1 [(buf.validate.field).string.min_len = 3]; }`})},
		protocompile.ResolverFunc(func(path string) (protocompile.SearchResult, error) {
			d, err := protoregistry.GlobalFiles.FindFileByPath(path)
			return protocompile.SearchResult{Desc: d}, err
		}),
	})}
	files, err := c.Compile(testCtx(t), "v.proto")
	must(t, err)
	d := files[0].Messages().ByName("Named")
	named := func(s string) *dynamicpb.Message {
		m := dynamicpb.NewMessage(d)
		m.Set(d.Fields().ByName("name"), protoreflect.ValueOfString(s))
		return m
	}
	v, err := protovalidate.New(nil)
	must(t, err)

	nc := connect(t, startServer(t))
	calls := 0
	md := rpc.MethodDescriptor{Service: "v.S", Name: "M", Subject: "v.m"}
	server := rpc.NewServer(nc, rpc.WithServerMiddleware(v.UnaryServer()))
	server.RegisterService(rpc.Service{Descriptor: rpc.ServiceDescriptor{Name: "v.S"}, Methods: []rpc.Method{
		rpc.NewMethod(md, func() *dynamicpb.Message { return dynamicpb.NewMessage(d) }, func(_ context.Context, m *dynamicpb.Message) (*dynamicpb.Message, error) {
			calls++
			return m, nil
		}),
	}})
	must(t, server.Start(testCtx(t)))
	defer stop(t, server)
	client := rpc.NewClient(nc)
	must(t, client.Call(testCtx(t), md, named("Ada"), dynamicpb.NewMessage(d)))
	err = client.Call(testCtx(t), md, named("x"), dynamicpb.NewMessage(d))
	var se *status.Error
	if !errors.As(err, &se) || se.Code() != status.InvalidArgument || len(se.Details()) != 1 || se.Details()[0].MessageName() != "buf.validate.Violations" || !strings.Contains(se.Message(), "name") {
		t.Errorf("invalid request: %v", err)
	}
	if calls != 1 {
		t.Errorf("the handler ran %d times", calls)
	}
	if err := rpc.NewClient(nc, rpc.WithClientMiddleware(v.UnaryClient())).Call(testCtx(t), rpc.MethodDescriptor{Service: "v.S", Name: "Nobody", Subject: "nobody"}, named("x"), dynamicpb.NewMessage(d)); !errors.Is(err, status.ErrInvalidArgument) {
		t.Errorf("client side: %v", err)
	}

	next := func(context.Context, *middleware.Delivery) error { return nil }
	must(t, v.Consumer()(testCtx(t), &middleware.Delivery{Message: named("Ada")}, next))
	if err := v.Consumer()(testCtx(t), &middleware.Delivery{Message: named("x"), Stream: "S"}, next); err == nil || !strings.HasPrefix(err.Error(), "dead-lettered") {
		t.Errorf("invalid JetStream event: %v", err)
	}
	if err := v.Consumer()(testCtx(t), &middleware.Delivery{Message: named("x")}, next); err == nil || strings.HasPrefix(err.Error(), "dead-lettered") {
		t.Errorf("invalid Core event: %v", err)
	}
	if err := v.Publisher()(testCtx(t), &middleware.Publication{Message: named("x")}, func(context.Context, *middleware.Publication) error { return nil }); err == nil {
		t.Error("an invalid event was published")
	}
}
