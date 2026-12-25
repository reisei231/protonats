package rpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/reisei231/protonats/internal/protocol"
	"github.com/reisei231/protonats/metadata"
	"github.com/reisei231/protonats/middleware"
	"github.com/reisei231/protonats/status"
)

// WithStreamWindow replaces the number of messages that may be on their way or
// waiting for Recv.
func WithStreamWindow(n int) CallOption {
	return func(o *callOptions) { o.cfg.StreamWindow = n }
}

// WithIdleTimeout replaces the time after which a silent peer is given up. The
// server applies it as well.
func WithIdleTimeout(d time.Duration) CallOption {
	return func(o *callOptions) { o.cfg.IdleTimeout = d }
}

// ClientStream receives the responses of a server streaming call. Read it until
// an error, or call Close; otherwise the stream stays open until the context of
// the call ends. Recv must not be called concurrently.
type ClientStream[T proto.Message] struct {
	s          middleware.ClientStream
	newMessage func() T
}

// OpenStream is called by generated code.
func OpenStream[T proto.Message](ctx context.Context, c Caller, m MethodDescriptor, req proto.Message, newMessage func() T, opts ...CallOption) (*ClientStream[T], error) {
	s, err := c.Stream(ctx, m, req, opts...)
	if err != nil {
		return nil, err
	}
	return &ClientStream[T]{s: s, newMessage: newMessage}, nil
}

// Recv returns the next message, or io.EOF after the server has ended the
// stream successfully. Other errors are *status.Error values. All messages sent
// before an error of the server are returned first.
func (s *ClientStream[T]) Recv() (T, error) {
	m := s.newMessage()
	if err := s.s.Recv(m); err != nil {
		var zero T
		return zero, err
	}
	return m, nil
}

// All iterates over the remaining messages. An error is the last element. The
// stream is closed when the loop ends.
func (s *ClientStream[T]) All() iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		defer s.Close()
		for {
			m, err := s.Recv()
			if errors.Is(err, io.EOF) {
				return
			}
			if !yield(m, err) || err != nil {
				return
			}
		}
	}
}

// Close abandons the stream and tells the server to cancel the handler. It is
// safe to call repeatedly and after the end.
func (s *ClientStream[T]) Close() { s.s.Close() }

var errClosed = status.New(status.Canceled, "the stream was closed by the caller")

// Stream implements Caller. It returns when the server has accepted the call.
// Streams are never retried.
func (c *Client) Stream(ctx context.Context, d MethodDescriptor, req proto.Message, opts ...CallOption) (middleware.ClientStream, error) {
	if !d.ServerStreaming {
		return nil, status.New(status.Internal, "the method does not return a stream")
	}
	cfg, err := c.method(d)
	if err != nil {
		return nil, status.Wrap(status.FailedPrecondition, err, "invalid client configuration")
	}
	o := callOptions{cfg: cfg, requestID: metadata.NewID()}
	for _, opt := range opts {
		opt(&o)
	}
	if err := o.cfg.validateStream(); err != nil {
		return nil, status.Wrap(status.InvalidArgument, err, "invalid call options")
	}
	if o.cfg.MaxAttempts > 1 {
		return nil, status.New(status.InvalidArgument, "streams are not retried")
	}
	info := middleware.RPCInfo{Service: d.Service, Method: d.Name, Subject: d.Subject}
	s, err := middleware.ChainStreamClient(info, c.streams, func(ctx context.Context, req proto.Message) (middleware.ClientStream, error) {
		return c.open(ctx, d.Subject, &o, req)
	})(ctx, req)
	if err != nil {
		return nil, typed(err)
	}
	return s, nil
}

// clientStream is the client side of one stream. The subscription callback
// checks the protocol and queues data frames; Recv takes them out.
type clientStream struct {
	nc     *nats.Conn
	sub    *nats.Subscription
	ctx    context.Context
	cancel context.CancelFunc
	params protocol.StreamParams
	frames chan []byte   // capacity is the window, so a conforming server never blocks
	opened chan struct{} // closed by the accept frame
	done   chan struct{} // closed after err is set

	mu       sync.Mutex
	id       string
	control  string
	received uint64
	consumed uint64
	acked    uint64
	lastSeen time.Time
	err      error
}

func (c *Client) open(ctx context.Context, subject string, o *callOptions, req proto.Message) (*clientStream, error) {
	if ctx.Err() != nil {
		return nil, contextError(ctx)
	}
	body, err := proto.Marshal(req)
	if err != nil {
		return nil, status.Wrap(status.InvalidArgument, err, "cannot encode the request")
	}
	h := nats.Header{}
	if err := protocol.WriteContext(ctx, h, o.requestID); err != nil {
		return nil, status.Wrap(status.InvalidArgument, err, "invalid request headers")
	}
	if size := int64(len(body) + protocol.HeaderSize(h) + 256); size > c.nc.MaxPayload() && c.nc.MaxPayload() > 0 {
		return nil, status.New(status.ResourceExhausted, "request is larger than the server's max_payload")
	}
	s := &clientStream{
		nc:       c.nc,
		params:   protocol.StreamParams{Window: uint64(o.cfg.StreamWindow), Idle: o.cfg.IdleTimeout},
		frames:   make(chan []byte, o.cfg.StreamWindow),
		opened:   make(chan struct{}),
		done:     make(chan struct{}),
		lastSeen: time.Now(),
	}
	if o.cfg.Timeout > 0 {
		s.ctx, s.cancel = context.WithTimeout(ctx, o.cfg.Timeout)
	} else {
		s.ctx, s.cancel = context.WithCancel(ctx)
	}
	h.Set(protocol.HeaderStream, protocol.FrameOpen)
	s.params.Write(h)
	if deadline, ok := s.ctx.Deadline(); ok {
		h.Set(protocol.HeaderTimeout, protocol.FormatTimeout(time.Until(deadline)))
	}
	inbox := c.nc.NewInbox()
	if s.sub, err = c.nc.Subscribe(inbox, s.receive); err != nil {
		s.cancel()
		return nil, status.Wrap(status.Unavailable, err, "stream could not be opened")
	}
	go s.monitor()
	if err := c.nc.PublishMsg(&nats.Msg{Subject: subject, Reply: inbox, Header: h, Data: body}); err != nil {
		s.fail(status.Wrap(status.Unavailable, err, "stream could not be opened"), false)
		return nil, s.err
	}
	select {
	case <-s.opened:
		return s, nil
	case <-s.done:
		select {
		case <-s.opened: // a short stream may have ended already
			return s, nil
		default:
			return nil, s.err
		}
	}
}

// fail ends the stream with the first error. The server is told unless it has
// ended the stream itself.
func (s *clientStream) fail(err error, tell bool) {
	s.mu.Lock()
	if s.err != nil {
		s.mu.Unlock()
		return
	}
	s.err = err
	control, idle := s.control, s.params.Idle
	s.mu.Unlock()
	close(s.done)
	if tell && control == "" {
		// The server may just be accepting. Wait for that frame to cancel the
		// stream; without it the server notices only after the idle timeout.
		_ = s.sub.AutoUnsubscribe(1)
		time.AfterFunc(idle, func() { _ = s.sub.Unsubscribe() })
	} else {
		_ = s.sub.Unsubscribe()
	}
	if tell && control != "" {
		s.send(control, protocol.FrameCancel, 0)
	}
	s.cancel()
}

func (s *clientStream) send(control, kind string, seq uint64) {
	h := nats.Header{}
	protocol.MarkFrame(h, kind, s.id, seq)
	_ = s.nc.PublishMsg(&nats.Msg{Subject: control, Header: h}) // the idle timeout covers a loss
}

// receive runs on the subscription goroutine.
func (s *clientStream) receive(m *nats.Msg) {
	kind := m.Header.Get(protocol.HeaderStream)
	if kind == "" {
		// The call was refused before a stream existed.
		if m.Header.Get("Status") == "503" && len(m.Data) == 0 {
			s.fail(status.Wrap(status.Unavailable, nats.ErrNoResponders, "no server is listening"), false)
			return
		}
		_, err := protocol.ReadResponse(m)
		if err == nil {
			err = status.New(status.DataLoss, "the server answered without a stream")
		}
		s.fail(err, false)
		return
	}
	if v := m.Header.Get(protocol.HeaderVersion); v != protocol.Version {
		s.fail(status.Wrap(status.DataLoss, protocol.ErrVersion, "stream uses another protocol version"), true)
		return
	}
	seq, err := protocol.ReadSeq(m.Header)
	if err != nil {
		s.fail(status.Wrap(status.DataLoss, err, "malformed stream frame"), true)
		return
	}
	id := m.Header.Get(protocol.HeaderStreamID)
	if kind == protocol.FrameAccept {
		s.accept(id, m.Header)
		return
	}
	s.mu.Lock()
	if id == "" || id != s.id {
		s.mu.Unlock()
		return // not our stream
	}
	s.lastSeen = time.Now()
	want := s.received
	if kind == protocol.FrameData {
		want++
	}
	if seq != want {
		s.mu.Unlock()
		s.fail(status.Errorf(status.DataLoss, "stream messages were lost: got number %d, want %d", seq, want), true)
		return
	}
	s.received = want
	s.mu.Unlock()

	switch kind {
	case protocol.FrameData:
		select {
		case s.frames <- m.Data:
		default:
			s.fail(status.New(status.DataLoss, "the server exceeded the stream window"), true)
		}
	case protocol.FrameEnd:
		_, err := protocol.ReadResponse(m)
		if err == nil {
			err = io.EOF
		}
		s.fail(err, false)
	}
}

func (s *clientStream) accept(id string, h nats.Header) {
	p, err := protocol.ReadStreamParams(h)
	control := h.Get(protocol.HeaderStreamControl)
	if err != nil || id == "" || control == "" || p.Window > s.params.Window {
		s.fail(status.New(status.DataLoss, "malformed stream frame"), false)
		return
	}
	s.mu.Lock()
	if s.id != "" {
		s.mu.Unlock()
		return
	}
	s.id, s.control, s.params, s.lastSeen = id, control, p, time.Now()
	late := s.err != nil
	s.mu.Unlock()
	if late { // the caller has given up while the frame was on its way
		s.send(control, protocol.FrameCancel, 0)
		return
	}
	close(s.opened)
}

// monitor ends the stream with its context and when the server has vanished. It
// also tells the server that the client is alive.
func (s *clientStream) monitor() {
	s.mu.Lock()
	idle := s.params.Idle
	s.mu.Unlock()
	t := time.NewTicker(idle / 3)
	defer t.Stop()
	opened := s.opened
	for {
		select {
		case <-s.done:
			return
		case <-s.ctx.Done():
			s.fail(contextError(s.ctx), true)
			return
		case <-opened:
			opened = nil
			s.mu.Lock()
			idle = s.params.Idle // as accepted by the server
			s.mu.Unlock()
			t.Reset(idle / 3)
		case now := <-t.C:
			s.mu.Lock()
			lost := now.Sub(s.lastSeen) > idle
			control, seq := s.control, s.consumed
			s.mu.Unlock()
			if lost {
				s.fail(status.Errorf(status.Unavailable, "nothing was heard from the server for %s", idle), true)
				return
			}
			if control != "" {
				s.send(control, protocol.FrameAck, seq)
			}
		}
	}
}

// Recv implements middleware.ClientStream.
func (s *clientStream) Recv(m proto.Message) error {
	var body []byte
	select {
	case body = <-s.frames:
	default:
		select {
		case body = <-s.frames:
		case <-s.done:
			select { // messages queued before the end come first
			case body = <-s.frames:
			default:
				return s.err
			}
		}
	}
	s.mu.Lock()
	s.consumed++
	seq, control := s.consumed, s.control
	due := seq-s.acked >= (s.params.Window+1)/2 && s.err == nil
	if due {
		s.acked = seq
	}
	s.mu.Unlock()
	if due {
		s.send(control, protocol.FrameAck, seq)
	}
	proto.Reset(m)
	if err := proto.Unmarshal(body, m); err != nil {
		err := status.Wrap(status.DataLoss, err, fmt.Sprintf("cannot decode a stream message as %s", m.ProtoReflect().Descriptor().FullName()))
		s.fail(err, true)
		return err
	}
	return nil
}

// Close implements middleware.ClientStream.
func (s *clientStream) Close() {
	s.fail(errClosed, true)
	for { // a closed stream returns nothing more
		select {
		case <-s.frames:
		default:
			return
		}
	}
}
