package integration

import (
	"bytes"
	"context"
	"errors"
	"io"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/reisei231/protonats"
	"github.com/reisei231/protonats/config"
	fixturesv1 "github.com/reisei231/protonats/integration/gen/fixtures/v1"
	"github.com/reisei231/protonats/metadata"
	"github.com/reisei231/protonats/middleware"
	"github.com/reisei231/protonats/rpc"
	"github.com/reisei231/protonats/status"
)

type numbers = *rpc.ServerStream[*fixturesv1.Number]

type counter struct {
	fixturesv1.UnimplementedCounterNATSServer
	count func(context.Context, *fixturesv1.CountRequest, numbers) error
}

func (c counter) Count(ctx context.Context, r *fixturesv1.CountRequest, s numbers) error {
	return c.count(ctx, r, s)
}

func (c counter) Slow(ctx context.Context, r *fixturesv1.CountRequest, s numbers) error {
	return c.count(ctx, r, s)
}

func countAll(_ context.Context, r *fixturesv1.CountRequest, s numbers) error {
	for i := r.From; i < r.To; i++ {
		if err := s.Send(&fixturesv1.Number{Value: i}); err != nil {
			return err
		}
	}
	return nil
}

func serveCounter(t testing.TB, nc *nats.Conn, h func(context.Context, *fixturesv1.CountRequest, numbers) error, opts ...rpc.ServerOption) *rpc.Server {
	t.Helper()
	s := rpc.NewServer(nc, opts...)
	fixturesv1.RegisterCounterNATSServer(s, counter{count: h})
	must(t, s.Start(testCtx(t)))
	t.Cleanup(func() { stop(t, s) })
	return s
}

func counterClient(nc *nats.Conn, opts ...rpc.ClientOption) fixturesv1.CounterNATSClient {
	return fixturesv1.NewCounterNATSClient(rpc.NewClient(nc, opts...))
}

func collect(s *rpc.ClientStream[*fixturesv1.Number]) (out []int32, err error) {
	for n, err := range s.All() {
		if err != nil {
			return out, err
		}
		out = append(out, n.Value)
	}
	return out, nil
}

func TestStream(t *testing.T) {
	srv := startServer(t)
	serveCounter(t, connect(t, srv), countAll)
	serveCounter(t, connect(t, srv), countAll)
	c := counterClient(connect(t, srv))
	for _, n := range []int32{0, 1, 63, 64, 65, 5000} {
		s, err := c.Count(testCtx(t), &fixturesv1.CountRequest{From: 0, To: n})
		must(t, err)
		got, err := collect(s)
		must(t, err)
		if len(got) != int(n) {
			t.Fatalf("got %d messages, want %d", len(got), n)
		}
		for i, v := range got {
			if v != int32(i) {
				t.Fatalf("message %d has value %d", i, v)
			}
		}
		if _, err := s.Recv(); !errors.Is(err, io.EOF) {
			t.Errorf("after the end: %v", err)
		}
	}
	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() {
			s, err := c.Count(testCtx(t), &fixturesv1.CountRequest{To: 300})
			if err != nil {
				t.Error(err)
				return
			}
			if got, err := collect(s); err != nil || len(got) != 300 {
				t.Errorf("%d messages, %v", len(got), err)
			}
		})
	}
	wg.Wait()
}

func TestStreamErrors(t *testing.T) {
	srv := startServer(t)
	nc := connect(t, srv)
	log := &errorLog{}
	secret := errors.New("password=hunter2")
	serveCounter(t, nc, func(_ context.Context, r *fixturesv1.CountRequest, s numbers) error {
		if r.From == 9 {
			panic("boom")
		}
		must(t, s.Send(&fixturesv1.Number{Value: 1}))
		if r.From == 1 {
			e, err := status.New(status.NotFound, "no more").WithDetails(&fixturesv1.Task{Id: "d"})
			must(t, err)
			return e
		}
		if r.From == 2 {
			return s.Send(&fixturesv1.Number{Padding: make([]byte, 2<<20)})
		}
		return secret
	}, rpc.WithErrorHandler(log.handle))
	c := counterClient(nc)
	for from, want := range map[int32]error{0: status.ErrInternal, 1: status.ErrNotFound, 2: status.ErrResourceExhausted, 9: status.ErrInternal} {
		s, err := c.Count(testCtx(t), &fixturesv1.CountRequest{From: from})
		must(t, err)
		got, err := collect(s)
		if !errors.Is(err, want) || strings.Contains(err.Error(), "hunter2") || (len(got) != 1) != (from == 9) {
			t.Errorf("from %d: %v, %v", from, got, err)
		}
		var se *status.Error
		if from == 1 && (!errors.As(err, &se) || se.Message() != "no more" || len(se.Details()) != 1) {
			t.Errorf("details are missing: %v", err)
		}
	}
	if !log.has(secret) {
		t.Error("the internal error was not reported")
	}
	var p *middleware.PanicError
	if !errors.As(log.all(), &p) {
		t.Error("the panic was not reported")
	}

	// Nobody serves; a unary method is not a stream and the other way round.
	other := counterClient(connect(t, startServer(t)))
	if _, err := other.Count(testCtx(t), &fixturesv1.CountRequest{}); !errors.Is(err, status.ErrUnavailable) || !errors.Is(err, nats.ErrNoResponders) {
		t.Errorf("without a server: %v", err)
	}
	d := fixturesv1.CounterNATSDescriptor()
	unary, stream := d.Methods[2], d.Methods[0]
	unary.ServerStreaming, stream.ServerStreaming = true, false
	raw := rpc.NewClient(nc)
	if _, err := raw.Stream(testCtx(t), unary, &fixturesv1.CountRequest{}); !errors.Is(err, status.ErrUnimplemented) {
		t.Errorf("stream call of a unary method: %v", err)
	}
	if err := raw.Call(testCtx(t), stream, &fixturesv1.CountRequest{}, &fixturesv1.Number{}); !errors.Is(err, status.ErrUnimplemented) {
		t.Errorf("unary call of a stream method: %v", err)
	}
	if _, err := c.Count(testCtx(t), &fixturesv1.CountRequest{}, rpc.WithStreamWindow(0)); !errors.Is(err, status.ErrInvalidArgument) {
		t.Errorf("window 0: %v", err)
	}
}

// A slow receiver holds the sender back, and heartbeats keep the stream open.
func TestStreamBackpressure(t *testing.T) {
	srv := startServer(t)
	var sent atomic.Int32
	serveCounter(t, connect(t, srv), func(_ context.Context, r *fixturesv1.CountRequest, s numbers) error {
		for i := r.From; i < r.To; i++ {
			if err := s.Send(&fixturesv1.Number{Value: i}); err != nil {
				return err
			}
			sent.Add(1)
		}
		return nil
	})
	s, err := counterClient(connect(t, srv)).Slow(testCtx(t), &fixturesv1.CountRequest{To: 20})
	must(t, err)
	time.Sleep(time.Second) // more than three idle timeouts
	if n := sent.Load(); n != 4 {
		t.Errorf("%d messages were sent to a receiver that does not read, the window is 4", n)
	}
	for i := range 6 {
		if n, err := s.Recv(); err != nil || n.Value != int32(i) {
			t.Fatalf("message %d: %v %v", i, n, err)
		}
		time.Sleep(10 * time.Millisecond)
		if n := sent.Load(); n > int32(i)+5 {
			t.Errorf("%d messages were sent after %d were read", n, i+1)
		}
	}
	got, err := collect(s)
	if err != nil || len(got) != 14 {
		t.Errorf("%d messages, %v", len(got), err)
	}
}

// Every way a client leaves cancels the handler.
func TestStreamCancel(t *testing.T) {
	srv := startServer(t)
	ended := make(chan error, 1)
	endless := func(ctx context.Context, _ *fixturesv1.CountRequest, s numbers) error {
		for {
			if err := s.Send(&fixturesv1.Number{}); err != nil {
				ended <- err
				return err
			}
			if ctx.Err() != nil && s.Send(&fixturesv1.Number{}) == nil {
				t.Error("Send succeeded after the end")
			}
		}
	}
	log := &errorLog{}
	serveCounter(t, connect(t, srv), endless, rpc.WithErrorHandler(log.handle))
	wait := func(what string, limit time.Duration, code status.Code) {
		t.Helper()
		select {
		case err := <-ended:
			if status.CodeOf(err) != code {
				t.Errorf("%s: the handler got %v", what, err)
			}
		case <-time.After(limit):
			t.Fatalf("%s: the handler was not stopped", what)
		}
	}
	c := counterClient(connect(t, srv))

	s, err := c.Count(testCtx(t), &fixturesv1.CountRequest{})
	must(t, err)
	s.Close()
	s.Close()
	if _, err := s.Recv(); !errors.Is(err, status.ErrCanceled) {
		t.Errorf("Recv after Close: %v", err)
	}
	wait("Close", time.Second, status.Canceled)

	ctx, cancel := context.WithCancel(testCtx(t))
	s, err = c.Count(ctx, &fixturesv1.CountRequest{})
	must(t, err)
	cancel()
	if _, err := collect(s); !errors.Is(err, status.ErrCanceled) || !errors.Is(err, context.Canceled) {
		t.Errorf("after cancel: %v", err)
	}
	wait("context", time.Second, status.Canceled)

	s, err = c.Count(testCtx(t), &fixturesv1.CountRequest{}, rpc.WithTimeout(200*time.Millisecond))
	must(t, err)
	for err == nil {
		_, err = s.Recv()
	}
	if !errors.Is(err, status.ErrDeadlineExceeded) {
		t.Errorf("after the deadline: %v", err)
	}
	select {
	case <-ended: // canceled by the client or by its own deadline
	case <-time.After(time.Second):
		t.Fatal("deadline: the handler was not stopped")
	}

	// The process dies without a word.
	nc, err := nats.Connect(srv.ClientURL())
	must(t, err)
	_, err = counterClient(nc).Count(testCtx(t), &fixturesv1.CountRequest{}, rpc.WithIdleTimeout(300*time.Millisecond))
	must(t, err)
	nc.Close()
	wait("client lost", 2*time.Second, status.Canceled)
	if err := log.all(); err != nil {
		t.Errorf("client cancellations were reported as errors: %v", err)
	}
}

func TestStreamServerLost(t *testing.T) {
	srv := startServer(t)
	snc, err := nats.Connect(srv.ClientURL())
	must(t, err)
	s := rpc.NewServer(snc)
	fixturesv1.RegisterCounterNATSServer(s, counter{count: func(ctx context.Context, _ *fixturesv1.CountRequest, s numbers) error {
		_ = s.Send(&fixturesv1.Number{Value: 7})
		<-ctx.Done()
		return ctx.Err()
	}})
	must(t, s.Start(testCtx(t)))
	st, err := counterClient(connect(t, srv)).Count(testCtx(t), &fixturesv1.CountRequest{}, rpc.WithIdleTimeout(300*time.Millisecond))
	must(t, err)
	n, err := st.Recv()
	must(t, err)
	if n.Value != 7 {
		t.Errorf("value %d", n.Value)
	}
	time.Sleep(500 * time.Millisecond) // heartbeats keep it open
	snc.Close()
	start := time.Now()
	if _, err := st.Recv(); !errors.Is(err, status.ErrUnavailable) || time.Since(start) > 2*time.Second {
		t.Errorf("after %s: %v", time.Since(start), err)
	}
}

// Frames lost during a reconnect are detected; an idle stream survives one.
func TestStreamReconnect(t *testing.T) {
	srv := startServer(t)
	addr := srv.Addr().String()
	fast := []nats.Option{nats.ReconnectWait(20 * time.Millisecond), nats.MaxReconnects(-1)}
	resume := make(chan struct{})
	serveCounter(t, connect(t, srv, fast...), func(_ context.Context, r *fixturesv1.CountRequest, s numbers) error {
		if err := s.Send(&fixturesv1.Number{Value: 1}); err != nil {
			return err
		}
		<-resume
		return s.Send(&fixturesv1.Number{Value: 2})
	})
	cnc := connect(t, srv, fast...)
	s, err := counterClient(cnc).Count(testCtx(t), &fixturesv1.CountRequest{}, rpc.WithIdleTimeout(5*time.Second))
	must(t, err)
	_, err = s.Recv()
	must(t, err)
	srv.Shutdown()
	srv.WaitForShutdown()
	restartOn(t, addr)
	eventually(t, "reconnect", cnc.IsConnected)
	must(t, cnc.Flush())
	time.Sleep(300 * time.Millisecond) // the server side reconnects as well
	close(resume)
	got, err := collect(s)
	if err != nil || len(got) != 1 || got[0] != 2 {
		t.Errorf("idle stream after a reconnect: %v %v", got, err)
	}
}

// A misbehaving server cannot confuse or flood the client.
func TestStreamCorruptFrames(t *testing.T) {
	nc := connect(t, startServer(t))
	d := fixturesv1.CounterNATSDescriptor().Methods[0]
	body, _ := proto.Marshal(&fixturesv1.Number{Value: 1})
	frame := func(kind, seq string, extra ...string) nats.Header {
		h := nats.Header{"Protonats-Version": {"1"}, "Protonats-Stream": {kind}, "Protonats-Stream-Id": {"x"}, "Protonats-Stream-Seq": {seq}}
		for i := 0; i < len(extra); i += 2 {
			h.Set(extra[i], extra[i+1])
		}
		return h
	}
	accept := frame("accept", "0", "Protonats-Stream-Control", "ctl.x", "Protonats-Stream-Window", "2", "Protonats-Stream-Idle-Timeout", "300")
	for name, c := range map[string]struct {
		frames []nats.Header
		body   []byte
		want   error
	}{
		"gap":              {[]nats.Header{accept, frame("data", "1"), frame("data", "3")}, body, status.ErrDataLoss},
		"lost before end":  {[]nats.Header{accept, frame("data", "1"), frame("end", "2", "Protonats-Status", "0")}, body, status.ErrDataLoss},
		"lost, heartbeat":  {[]nats.Header{accept, frame("heartbeat", "1")}, nil, status.ErrDataLoss},
		"window exceeded":  {[]nats.Header{accept, frame("data", "1"), frame("data", "2"), frame("data", "3"), frame("data", "4")}, body, nil},
		"end without code": {[]nats.Header{accept, frame("end", "0")}, nil, status.ErrDataLoss},
		"bad sequence":     {[]nats.Header{accept, frame("data", "one")}, body, status.ErrDataLoss},
		"bad body":         {[]nats.Header{accept, frame("data", "1")}, []byte{0xff}, status.ErrDataLoss},
		"foreign stream":   {[]nats.Header{accept, frame("end", "5", "Protonats-Stream-Id", "y"), frame("end", "0", "Protonats-Status", "5")}, nil, status.ErrNotFound},
		"wide accept":      {[]nats.Header{frame("accept", "0", "Protonats-Stream-Control", "c", "Protonats-Stream-Window", "9999", "Protonats-Stream-Idle-Timeout", "300")}, nil, status.ErrDataLoss},
		"unary response":   {[]nats.Header{{"Protonats-Version": {"1"}, "Protonats-Status": {"0"}}}, nil, status.ErrDataLoss},
		"silence":          {nil, nil, status.ErrUnavailable},
	} {
		t.Run(name, func(t *testing.T) {
			sub, err := nc.Subscribe(d.Subject, func(m *nats.Msg) {
				for _, h := range c.frames {
					_ = nc.PublishMsg(&nats.Msg{Subject: m.Reply, Header: h, Data: c.body})
				}
			})
			must(t, err)
			defer func() { _ = sub.Unsubscribe() }()
			s, err := counterClient(nc).Count(testCtx(t), &fixturesv1.CountRequest{}, rpc.WithStreamWindow(2), rpc.WithIdleTimeout(300*time.Millisecond))
			if err == nil {
				if c.want == nil {
					time.Sleep(50 * time.Millisecond) // let the queue overflow
				}
				_, err = collect(s)
			}
			want := c.want
			if want == nil {
				want = status.ErrDataLoss
			}
			if !errors.Is(err, want) {
				t.Errorf("error %v, want %v", err, want)
			}
		})
	}
}

// The documented protocol works with plain nats.go.
func TestStreamPlainClient(t *testing.T) {
	nc := connect(t, startServer(t))
	serveCounter(t, nc, countAll)
	inbox := nc.NewInbox()
	sub, err := nc.SubscribeSync(inbox)
	must(t, err)
	subject := fixturesv1.Counter_Count_NATSSubject
	body, _ := proto.Marshal(&fixturesv1.CountRequest{To: 5})
	open := func(h nats.Header) {
		must(t, nc.PublishMsg(&nats.Msg{Subject: subject, Reply: inbox, Header: h, Data: body}))
	}
	open(nats.Header{"Protonats-Stream": {"open"}, "Protonats-Stream-Window": {"2"}, "Protonats-Stream-Idle-Timeout": {"60000"}})
	var kinds []string
	control := ""
	for len(kinds) == 0 || kinds[len(kinds)-1] != "end" {
		m, err := sub.NextMsg(2 * time.Second)
		must(t, err)
		kinds = append(kinds, m.Header.Get("Protonats-Stream"))
		if c := m.Header.Get("Protonats-Stream-Control"); c != "" {
			control = c
		}
		if kinds[len(kinds)-1] == "data" {
			must(t, nc.PublishMsg(&nats.Msg{Subject: control, Header: nats.Header{"Protonats-Stream": {"ack"}, "Protonats-Stream-Seq": {m.Header.Get("Protonats-Stream-Seq")}}}))
		}
	}
	if s := strings.Join(kinds, " "); s != "accept data data data data data end" {
		t.Errorf("frames: %s", s)
	}
	for name, h := range map[string]nats.Header{
		"no window": {"Protonats-Stream": {"open"}, "Protonats-Stream-Idle-Timeout": {"1000"}},
		"no idle":   {"Protonats-Stream": {"open"}, "Protonats-Stream-Window": {"2"}},
		"bad kind":  {"Protonats-Stream": {"data"}},
	} {
		open(h)
		m, err := sub.NextMsg(2 * time.Second)
		must(t, err)
		if m.Header.Get("Protonats-Status") != "3" {
			t.Errorf("%s: %v", name, m.Header)
		}
	}
}

func TestStreamShutdown(t *testing.T) {
	srv := startServer(t)
	start := func(h func(context.Context, *fixturesv1.CountRequest, numbers) error) (*protonats.App, *rpc.ClientStream[*fixturesv1.Number]) {
		app, err := protonats.New(protonats.WithURL(srv.ClientURL()), protonats.WithErrorHandler((&errorLog{}).handle))
		must(t, err)
		fixturesv1.RegisterCounterNATSServer(app, counter{count: h})
		must(t, app.Start(testCtx(t)))
		s, err := counterClient(connect(t, srv)).Count(testCtx(t), &fixturesv1.CountRequest{})
		must(t, err)
		return app, s
	}
	app, s := start(func(_ context.Context, _ *fixturesv1.CountRequest, s numbers) error {
		<-s.Draining()
		return s.Send(&fixturesv1.Number{Value: 1})
	})
	stop(t, app)
	if got, err := collect(s); err != nil || len(got) != 1 {
		t.Errorf("graceful: %v %v", got, err)
	}
	app, s = start(func(ctx context.Context, _ *fixturesv1.CountRequest, _ numbers) error { <-ctx.Done(); return ctx.Err() })
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if err := app.Stop(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("forced stop: %v", err)
	}
	if _, err := collect(s); !errors.Is(err, status.ErrUnavailable) {
		t.Errorf("after a forced stop: %v", err)
	}
}

func TestStreamLimitAndMiddleware(t *testing.T) {
	nc := connect(t, startServer(t))
	release := make(chan struct{})
	var sent, received atomic.Int32
	server := func(ctx context.Context, info middleware.RPCInfo, req proto.Message, s middleware.ServerStream, next middleware.StreamHandler) error {
		if info.Method == "Count" && metadata.Incoming(ctx).Get("tenant") != "north" {
			return status.New(status.PermissionDenied, "no tenant")
		}
		return next(ctx, req, countingServer{s, &sent})
	}
	client := func(ctx context.Context, _ middleware.RPCInfo, req proto.Message, next middleware.StreamOpener) (middleware.ClientStream, error) {
		s, err := next(ctx, req)
		if err != nil {
			return nil, err
		}
		return countingClient{s, &received}, nil
	}
	resolver := config.NewResolver().AddCode(&config.Config{Server: config.Server{MaxStreams: new(1)}})
	serveCounter(t, nc, func(_ context.Context, _ *fixturesv1.CountRequest, s numbers) error {
		<-release
		return s.Send(&fixturesv1.Number{})
	}, rpc.WithServerConfig(resolver), rpc.WithStreamServerMiddleware(server))
	c := counterClient(nc, rpc.WithStreamClientMiddleware(client))
	denied, err := c.Count(testCtx(t), &fixturesv1.CountRequest{})
	must(t, err)
	if _, err := collect(denied); !errors.Is(err, status.ErrPermissionDenied) {
		t.Errorf("middleware: %v", err)
	}
	ctx := metadata.AppendOutgoing(testCtx(t), "tenant", "north")
	var s *rpc.ClientStream[*fixturesv1.Number]
	eventually(t, "a free slot", func() bool { s, err = c.Count(ctx, &fixturesv1.CountRequest{}); return err == nil })
	if _, err := c.Count(ctx, &fixturesv1.CountRequest{}); !errors.Is(err, status.ErrResourceExhausted) {
		t.Errorf("above max_streams: %v", err)
	}
	close(release)
	if got, err := collect(s); err != nil || len(got) != 1 || sent.Load() != 1 || received.Load() != 1 {
		t.Errorf("%v %v, sent %d, received %d", got, err, sent.Load(), received.Load())
	}
}

type countingServer struct {
	middleware.ServerStream
	n *atomic.Int32
}

func (s countingServer) Send(m proto.Message) error { s.n.Add(1); return s.ServerStream.Send(m) }

type countingClient struct {
	middleware.ClientStream
	n *atomic.Int32
}

func (s countingClient) Recv(m proto.Message) error {
	err := s.ClientStream.Recv(m)
	if err == nil {
		s.n.Add(1)
	}
	return err
}

func TestStreamNoGoroutineLeak(t *testing.T) {
	srv := startServer(t)
	nc := connect(t, srv)
	s := rpc.NewServer(nc)
	fixturesv1.RegisterCounterNATSServer(s, counter{count: countAll})
	must(t, s.Start(testCtx(t)))
	c := counterClient(nc)
	for i := range 50 {
		st, err := c.Count(testCtx(t), &fixturesv1.CountRequest{To: 200})
		must(t, err)
		if i%2 == 0 {
			_, err = st.Recv()
			must(t, err)
			st.Close()
			continue
		}
		_, err = collect(st)
		must(t, err)
	}
	stop(t, s)
	eventually(t, "goroutines to end", func() bool {
		buf := make([]byte, 1<<20)
		return !bytes.Contains(buf[:runtime.Stack(buf, true)], []byte("protonats/rpc."))
	})
	if n := nc.NumSubscriptions(); n != 0 {
		t.Errorf("%d subscriptions are left", n)
	}
}
