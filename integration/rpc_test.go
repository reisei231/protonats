package integration

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"

	usersv1 "github.com/reisei231/protonats/examples/quickstart/gen/users/v1"
	fixturesv1 "github.com/reisei231/protonats/integration/gen/fixtures/v1"
	"github.com/reisei231/protonats/metadata"
	"github.com/reisei231/protonats/middleware"
	"github.com/reisei231/protonats/rpc"
	"github.com/reisei231/protonats/status"
)

type userFunc func(context.Context, *usersv1.GetUserRequest) (*usersv1.User, error)

func (f userFunc) GetUser(ctx context.Context, r *usersv1.GetUserRequest) (*usersv1.User, error) {
	return f(ctx, r)
}

type echo struct {
	fixturesv1.UnimplementedEchoNATSServer
	say func(context.Context, *fixturesv1.Outer) (*fixturesv1.Outer, error)
}

func (e echo) Say(ctx context.Context, m *fixturesv1.Outer) (*fixturesv1.Outer, error) {
	return e.say(ctx, m)
}

func serveUsers(t testing.TB, nc *nats.Conn, f userFunc, opts ...rpc.ServerOption) *rpc.Server {
	t.Helper()
	s := rpc.NewServer(nc, opts...)
	usersv1.RegisterUserServiceNATSServer(s, f)
	must(t, s.Start(testCtx(t)))
	t.Cleanup(func() { stop(t, s) })
	return s
}

func users(nc *nats.Conn, opts ...rpc.ClientOption) usersv1.UserServiceNATSClient {
	return usersv1.NewUserServiceNATSClient(rpc.NewClient(nc, opts...))
}

const userSubject = "rpc.users.v1.UserService.GetUser"

func TestUnaryAndLoadBalancing(t *testing.T) {
	srv := startServer(t)
	var a, b atomic.Int32
	count := func(n *atomic.Int32) userFunc {
		return func(_ context.Context, r *usersv1.GetUserRequest) (*usersv1.User, error) {
			n.Add(1)
			return &usersv1.User{Id: r.Id}, nil
		}
	}
	serveUsers(t, connect(t, srv), count(&a))
	serveUsers(t, connect(t, srv), count(&b))
	c := users(connect(t, srv))
	for i := range 100 {
		id := fmt.Sprint(i)
		u, err := c.GetUser(testCtx(t), &usersv1.GetUserRequest{Id: id})
		must(t, err)
		if u.Id != id {
			t.Fatalf("got %q, want %q", u.Id, id)
		}
	}
	if a.Load() == 0 || b.Load() == 0 || a.Load()+b.Load() != 100 {
		t.Errorf("replicas handled %d and %d calls, want a split of 100", a.Load(), b.Load())
	}
}

// A plain NATS client without any Protonats headers can call a method.
func TestPlainNATSClient(t *testing.T) {
	srv := startServer(t)
	nc := connect(t, srv)
	serveUsers(t, nc, func(_ context.Context, r *usersv1.GetUserRequest) (*usersv1.User, error) {
		return &usersv1.User{Id: r.Id}, nil
	})
	body, _ := proto.Marshal(&usersv1.GetUserRequest{Id: "7"})
	m, err := nc.Request(userSubject, body, time.Second)
	must(t, err)
	var u usersv1.User
	must(t, proto.Unmarshal(m.Data, &u))
	if u.Id != "7" || m.Header.Get("Protonats-Status") != "0" || m.Header.Get("Protonats-Version") != "1" {
		t.Errorf("unexpected response %v %v", &u, m.Header)
	}

	for name, c := range map[string]struct {
		h    nats.Header
		body []byte
		want string
	}{
		"unknown version": {nats.Header{"Protonats-Version": {"9"}}, body, "12"},
		"bad timeout":     {nats.Header{"Protonats-Timeout": {"soon"}}, body, "3"},
		"bad metadata":    {nats.Header{"Protonats-Meta-x": {"%zz"}}, body, "3"},
		"bad body":        {nil, []byte{0xff, 0xff}, "3"},
		"huge headers":    {nats.Header{"X": {strings.Repeat("x", 20<<10)}}, body, "3"},
	} {
		m, err := nc.RequestMsg(&nats.Msg{Subject: userSubject, Header: c.h, Data: c.body}, time.Second)
		must(t, err)
		if got := m.Header.Get("Protonats-Status"); got != c.want {
			t.Errorf("%s: status %s, want %s", name, got, c.want)
		}
	}
}

func TestErrors(t *testing.T) {
	srv := startServer(t)
	nc := connect(t, srv)
	secret := errors.New("password=hunter2")
	log := &errorLog{}
	serveUsers(t, nc, func(_ context.Context, r *usersv1.GetUserRequest) (*usersv1.User, error) {
		switch r.Id {
		case "plain":
			return nil, secret
		case "panic":
			panic("hunter2")
		case "nil":
			return nil, nil
		case "wrapped":
			return nil, fmt.Errorf("outer: %w", status.Wrap(status.NotFound, secret, "нет такого\nпользователя 100%"))
		case "details":
			e, err := status.New(status.FailedPrecondition, "wait").WithDetails(durationpb.New(time.Minute))
			must(t, err)
			return nil, e
		}
		return &usersv1.User{}, nil
	}, rpc.WithErrorHandler(log.handle))
	c := users(nc)
	call := func(id string) error {
		_, err := c.GetUser(testCtx(t), &usersv1.GetUserRequest{Id: id})
		return err
	}
	for _, id := range []string{"plain", "panic", "nil"} {
		err := call(id)
		if !errors.Is(err, status.ErrInternal) || strings.Contains(err.Error(), "hunter2") {
			t.Errorf("%s: %v", id, err)
		}
	}
	if !log.has(secret) {
		t.Error("the original error did not reach the error handler")
	}
	var pe *middleware.PanicError
	if !errors.As(log.all(), &pe) || len(pe.Stack) == 0 {
		t.Error("the panic did not reach the error handler")
	}
	var se *status.Error
	if err := call("wrapped"); !errors.As(err, &se) || se.Code() != status.NotFound || se.Message() != "нет такого\nпользователя 100%" {
		t.Errorf("wrapped: %v", err)
	}
	if err := call("details"); !errors.As(err, &se) || len(se.Details()) != 1 {
		t.Fatalf("details: %v", err)
	}
	d, err := se.Details()[0].UnmarshalNew()
	must(t, err)
	if d.(*durationpb.Duration).AsDuration() != time.Minute {
		t.Errorf("detail = %v", d)
	}
	_, err = fixturesv1.NewEchoNATSClient(rpc.NewClient(nc)).Clear(testCtx(t), &emptypb.Empty{})
	if !errors.Is(err, status.ErrUnavailable) || !errors.Is(err, nats.ErrNoResponders) {
		t.Errorf("no responders: %v", err)
	}
}

func TestCorruptResponses(t *testing.T) {
	srv := startServer(t)
	nc := connect(t, srv)
	var reply atomic.Pointer[nats.Msg]
	_, err := nc.Subscribe(userSubject, func(m *nats.Msg) { _ = m.RespondMsg(reply.Load()) })
	must(t, err)
	for name, m := range map[string]*nats.Msg{
		"no headers":  {Data: []byte("hi")},
		"version":     {Header: nats.Header{"Protonats-Version": {"2"}, "Protonats-Status": {"0"}}},
		"status":      {Header: nats.Header{"Protonats-Version": {"1"}, "Protonats-Status": {"ok"}}},
		"broken body": {Header: nats.Header{"Protonats-Version": {"1"}, "Protonats-Status": {"0"}}, Data: []byte{0xff}},
	} {
		reply.Store(m)
		if _, err := users(nc).GetUser(testCtx(t), &usersv1.GetUserRequest{}); !errors.Is(err, status.ErrDataLoss) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestDeadlineAndCancel(t *testing.T) {
	srv := startServer(t)
	nc := connect(t, srv)
	budget := make(chan time.Duration, 10)
	canceled := make(chan struct{}, 10)
	serveUsers(t, nc, func(ctx context.Context, r *usersv1.GetUserRequest) (*usersv1.User, error) {
		d, _ := ctx.Deadline()
		budget <- time.Until(d)
		if r.Id == "slow" {
			<-ctx.Done()
			canceled <- struct{}{}
			return nil, ctx.Err()
		}
		return &usersv1.User{}, nil
	}, rpc.WithMaxTimeout(2*time.Second))
	c := users(nc)

	_, err := c.GetUser(testCtx(t), &usersv1.GetUserRequest{}, rpc.WithTimeout(time.Minute))
	must(t, err)
	if d := <-budget; d > 2*time.Second {
		t.Errorf("server budget %v exceeds its maximum", d)
	}
	start := time.Now()
	_, err = c.GetUser(testCtx(t), &usersv1.GetUserRequest{Id: "slow"}, rpc.WithTimeout(200*time.Millisecond))
	if !errors.Is(err, status.ErrDeadlineExceeded) || !errors.Is(err, context.DeadlineExceeded) && status.CodeOf(err) != status.DeadlineExceeded {
		t.Errorf("deadline: %v", err)
	}
	if d := <-budget; d > 200*time.Millisecond || time.Since(start) > time.Second {
		t.Errorf("remaining budget was not passed on: %v", d)
	}
	<-canceled

	ctx, cancel := context.WithCancel(testCtx(t))
	time.AfterFunc(50*time.Millisecond, cancel)
	_, err = c.GetUser(ctx, &usersv1.GetUserRequest{Id: "slow"})
	if !errors.Is(err, status.ErrCanceled) || !errors.Is(err, context.Canceled) {
		t.Errorf("cancel: %v", err)
	}
}

func TestRetry(t *testing.T) {
	srv := startServer(t)
	nc := connect(t, srv)
	var mu sync.Mutex
	var calls []metadata.Call
	var fail func(n int) error
	s := rpc.NewServer(nc)
	fixturesv1.RegisterEchoNATSServer(s, echo{say: func(ctx context.Context, m *fixturesv1.Outer) (*fixturesv1.Outer, error) {
		mu.Lock()
		calls = append(calls, metadata.CallFrom(ctx))
		n, f := len(calls), fail
		mu.Unlock()
		if err := f(n); err != nil {
			return nil, err
		}
		return m, nil
	}})
	must(t, s.Start(testCtx(t)))
	defer stop(t, s)
	c := fixturesv1.NewEchoNATSClient(rpc.NewClient(nc))
	run := func(f func(int) error, opts ...rpc.CallOption) ([]metadata.Call, error) {
		mu.Lock()
		calls, fail = nil, f
		mu.Unlock()
		_, err := c.Say(testCtx(t), &fixturesv1.Outer{}, opts...)
		mu.Lock()
		defer mu.Unlock()
		return calls, err
	}
	unavailable := status.New(status.Unavailable, "later")

	got, err := run(func(n int) error {
		if n < 3 {
			return unavailable
		}
		return nil
	})
	if err != nil || len(got) != 3 {
		t.Fatalf("%d calls, err %v; want success on the third", len(got), err)
	}
	for i, call := range got {
		if call.RequestID != got[0].RequestID || call.Attempt != i+1 {
			t.Errorf("attempt %d has identity %+v", i+1, call)
		}
	}
	if got, err = run(func(int) error { return unavailable }); len(got) != 3 || !errors.Is(err, status.ErrUnavailable) {
		t.Errorf("max_attempts: %d calls, %v", len(got), err)
	}
	if got, err = run(func(int) error { return status.New(status.InvalidArgument, "no") }); len(got) != 1 || !errors.Is(err, status.ErrInvalidArgument) {
		t.Errorf("permanent error: %d calls, %v", len(got), err)
	}
	// The first reply is lost: attempt_timeout makes room for a second attempt.
	if got, err = run(func(n int) error {
		if n == 1 {
			time.Sleep(400 * time.Millisecond)
		}
		return nil
	}); len(got) != 2 || err != nil {
		t.Errorf("attempt_timeout: %d calls, %v", len(got), err)
	}
	if got, _ = run(func(int) error { return unavailable }, rpc.WithMaxAttempts(1)); len(got) != 1 {
		t.Errorf("per-call max attempts ignored: %d calls", len(got))
	}
	// Methods without idempotent: true refuse retries.
	_, err = users(nc).GetUser(testCtx(t), &usersv1.GetUserRequest{}, rpc.WithMaxAttempts(2))
	if !errors.Is(err, status.ErrInvalidArgument) {
		t.Errorf("retry of a non-idempotent method: %v", err)
	}
}

func TestOverload(t *testing.T) {
	srv := startServer(t)
	nc := connect(t, srv)
	release := make(chan struct{})
	var running, peak atomic.Int32
	serveUsers(t, nc, func(context.Context, *usersv1.GetUserRequest) (*usersv1.User, error) {
		n := running.Add(1)
		defer running.Add(-1)
		for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
		}
		<-release
		return &usersv1.User{}, nil
	}, rpc.WithConcurrency(2), rpc.WithQueueSize(3))
	c := users(nc)
	results := make(chan error, 20)
	for range 20 {
		go func() {
			_, err := c.GetUser(testCtx(t), &usersv1.GetUserRequest{}, rpc.WithTimeout(10*time.Second))
			results <- err
		}()
	}
	for range 15 { // refused at once, while the handlers are still busy
		if err := <-results; !errors.Is(err, status.ErrResourceExhausted) {
			t.Fatalf("got %v, want ResourceExhausted", err)
		}
	}
	close(release)
	for range 5 {
		must(t, <-results)
	}
	if peak.Load() != 2 {
		t.Errorf("%d handlers ran at once, want 2", peak.Load())
	}
}

func TestPropagationAndMiddleware(t *testing.T) {
	srv := startServer(t)
	nc := connect(t, srv)
	const trace = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	inner := make(chan context.Context, 1)
	s := rpc.NewServer(nc)
	fixturesv1.RegisterSecondNATSServer(s, second(func(ctx context.Context, m *fixturesv1.Task) (*fixturesv1.Task, error) {
		inner <- ctx
		return m, nil
	}))
	must(t, s.Start(testCtx(t)))
	defer stop(t, s)
	next := fixturesv1.NewSecondNATSClient(rpc.NewClient(nc))

	var order []string
	mw := func(name string) middleware.UnaryServer {
		return func(ctx context.Context, info middleware.RPCInfo, req proto.Message, h middleware.UnaryHandler) (proto.Message, error) {
			order = append(order, name+" "+info.Method)
			return h(ctx, req)
		}
	}
	outer := make(chan context.Context, 1)
	serveUsers(t, nc, func(ctx context.Context, r *usersv1.GetUserRequest) (*usersv1.User, error) {
		outer <- ctx
		_, err := next.Say(ctx, &fixturesv1.Task{Id: r.Id})
		return &usersv1.User{}, err
	}, rpc.WithServerMiddleware(mw("a"), mw("b")))

	ctx := metadata.AppendOutgoing(testCtx(t), "Tenant", "северный 1", "tenant", "2")
	ctx = metadata.WithTraceContext(metadata.WithCorrelationID(ctx, "order-1"), trace, "k=v")
	_, err := users(nc).GetUser(ctx, &usersv1.GetUserRequest{}, rpc.WithRequestID("req-1"))
	must(t, err)
	o, i := <-outer, <-inner
	if v := metadata.Incoming(o)["tenant"]; len(v) != 2 || v[0] != "северный 1" {
		t.Errorf("metadata = %q", v)
	}
	if len(metadata.Incoming(i)) != 0 {
		t.Errorf("incoming metadata leaked into the next call: %v", metadata.Incoming(i))
	}
	co, ci := metadata.CallFrom(o), metadata.CallFrom(i)
	if co.RequestID != "req-1" || ci.RequestID == "req-1" || ci.CorrelationID != "order-1" || ci.TraceParent != trace || ci.TraceState != "k=v" {
		t.Errorf("identity: %+v, then %+v", co, ci)
	}
	if strings.Join(order, ",") != "a GetUser,b GetUser" {
		t.Errorf("middleware order %v", order)
	}

	// Client middleware can answer by itself.
	cached := users(nc, rpc.WithClientMiddleware(func(context.Context, middleware.RPCInfo, proto.Message, middleware.UnaryHandler) (proto.Message, error) {
		return &usersv1.User{Name: "cached"}, nil
	}))
	u, err := cached.GetUser(testCtx(t), &usersv1.GetUserRequest{})
	must(t, err)
	if u.Name != "cached" {
		t.Errorf("got %v", u)
	}
	if _, err := users(nc).GetUser(metadata.AppendOutgoing(testCtx(t), "bad key", "x"), &usersv1.GetUserRequest{}); !errors.Is(err, status.ErrInvalidArgument) {
		t.Errorf("invalid metadata key: %v", err)
	}
}

type second func(context.Context, *fixturesv1.Task) (*fixturesv1.Task, error)

func (f second) Say(ctx context.Context, m *fixturesv1.Task) (*fixturesv1.Task, error) {
	return f(ctx, m)
}

func TestServerStop(t *testing.T) {
	srv := startServer(t)
	nc := connect(t, srv)
	started := make(chan struct{})
	s := serveUsers(t, nc, func(ctx context.Context, r *usersv1.GetUserRequest) (*usersv1.User, error) {
		started <- struct{}{}
		time.Sleep(300 * time.Millisecond)
		return &usersv1.User{Id: "done"}, nil
	})
	result := make(chan error, 1)
	go func() {
		_, err := users(connect(t, srv)).GetUser(testCtx(t), &usersv1.GetUserRequest{})
		result <- err
	}()
	<-started
	stop(t, s)
	must(t, <-result) // the running call was finished
	if _, err := users(nc).GetUser(testCtx(t), &usersv1.GetUserRequest{}); !errors.Is(err, status.ErrUnavailable) {
		t.Errorf("after Stop: %v", err)
	}
	if !nc.IsConnected() {
		t.Error("Stop closed a connection it does not own")
	}

	blocked := rpc.NewServer(nc)
	gone := make(chan struct{})
	usersv1.RegisterUserServiceNATSServer(blocked, userFunc(func(ctx context.Context, _ *usersv1.GetUserRequest) (*usersv1.User, error) {
		started <- struct{}{}
		<-ctx.Done()
		close(gone)
		return nil, ctx.Err()
	}))
	must(t, blocked.Start(testCtx(t)))
	must(t, nc.PublishRequest(userSubject, "nobody", nil))
	<-started
	ctx, cancel := context.WithTimeout(testCtx(t), 50*time.Millisecond)
	defer cancel()
	if err := blocked.Stop(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("forced stop: %v", err)
	}
	<-gone
}

func TestStartFailureLeavesNothing(t *testing.T) {
	srv := startServer(t)
	nc := connect(t, srv)
	h := userFunc(func(context.Context, *usersv1.GetUserRequest) (*usersv1.User, error) { return &usersv1.User{}, nil })
	s := rpc.NewServer(nc)
	usersv1.RegisterUserServiceNATSServer(s, h)
	usersv1.RegisterUserServiceNATSServer(s, h) // the same subjects again
	if err := s.Start(testCtx(t)); err == nil || !strings.Contains(err.Error(), "both use subject") {
		t.Errorf("duplicate registration: %v", err)
	}
	if n := nc.NumSubscriptions(); n != 0 {
		t.Errorf("%d subscriptions are left", n)
	}
}
