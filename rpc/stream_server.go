package rpc

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/reisei231/protonats/internal/protocol"
	"github.com/reisei231/protonats/metadata"
	"github.com/reisei231/protonats/middleware"
	"github.com/reisei231/protonats/status"
)

const (
	maxStreamWindow = protocol.MaxStreamWindow
	minIdleTimeout  = protocol.MinStreamIdle
	maxIdleTimeout  = protocol.MaxStreamIdle
)

// ServerStream sends the responses of a server streaming method. The stream
// ends when the handler returns; its error becomes the final status.
type ServerStream[T proto.Message] struct{ s middleware.ServerStream }

// Send sends one message. It blocks while the client is behind by a full
// window, and fails when the call has ended: the client canceled or vanished,
// the deadline has passed or the server was stopped. A nil error does not mean
// that the client has received the message.
func (s *ServerStream[T]) Send(m T) error { return s.s.Send(m) }

// Draining is closed when the server starts to shut down. Handlers of endless
// streams should return then, otherwise the shutdown takes its whole timeout.
func (s *ServerStream[T]) Draining() <-chan struct{} { return s.s.Draining() }

var (
	errClientCanceled = status.New(status.Canceled, "the client canceled the stream")
	errClientLost     = status.New(status.Canceled, "the client stopped responding")
	errStopped        = status.New(status.Unavailable, "the server is shutting down")
)

// streamSet holds the open streams of a server. Clients send acknowledgements
// and cancellations to <control>.<stream ID>.
type streamSet struct {
	limit   int
	control string
	sub     *nats.Subscription

	mu       sync.Mutex
	open     map[string]*serverStream
	count    int
	draining chan struct{}
	stopped  bool
}

func (s *streamSet) init(limit int) {
	s.limit = limit
	s.open = map[string]*serverStream{}
	s.draining = make(chan struct{})
}

func (s *streamSet) listen(nc *nats.Conn) error {
	s.control = nc.NewInbox()
	sub, err := nc.Subscribe(s.control+".*", func(m *nats.Msg) {
		id := m.Subject[strings.LastIndexByte(m.Subject, '.')+1:]
		s.mu.Lock()
		st := s.open[id]
		s.mu.Unlock()
		if st != nil {
			st.receive(m)
		}
	})
	if err != nil {
		return fmt.Errorf("subscribe to stream control: %w", err)
	}
	s.sub = sub
	return nil
}

func (s *streamSet) drain() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.draining != nil && !s.stopped {
		s.stopped = true
		close(s.draining)
	}
}

// close ends the streams that are still open.
func (s *streamSet) close() {
	s.mu.Lock()
	left := make([]*serverStream, 0, len(s.open))
	for _, st := range s.open {
		left = append(left, st)
	}
	s.mu.Unlock()
	for _, st := range left {
		_ = st.end(errStopped)
		st.cancel(errStopped)
	}
	if s.sub != nil {
		_ = s.sub.Unsubscribe()
	}
}

func (s *streamSet) admit() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.count >= s.limit {
		return false
	}
	s.count++
	return true
}

func (s *streamSet) leave() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.count--
}

func (s *streamSet) add(st *serverStream) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.open[st.id] = st
}

func (s *streamSet) remove(st *serverStream) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.open, st.id)
}

// serverStream is the server side of one stream.
type serverStream struct {
	nc       *nats.Conn
	id       string
	inbox    string
	request  string // request ID
	params   protocol.StreamParams
	ctx      context.Context
	cancel   context.CancelCauseFunc
	draining <-chan struct{}
	wake     chan struct{} // an acknowledgement has arrived

	mu       sync.Mutex
	sent     uint64
	acked    uint64
	quiet    bool // nothing was sent since the last tick
	lastSeen time.Time
	ended    bool
}

// receiveStream runs on the subscription goroutine and must not block.
func (s *Server) receiveStream(e *endpoint, m *nats.Msg, received time.Time, opening bool) {
	switch {
	case !opening:
		s.refuse(e, m, status.New(status.Unimplemented, "the method returns a stream; open it with "+protocol.HeaderStream))
	case e.stream == nil:
		s.refuse(e, m, status.New(status.Unimplemented, "the method does not return a stream"))
	case !s.streams.admit():
		s.refuse(e, m, status.New(status.ResourceExhausted, "too many open streams"))
	default:
		s.wg.Go(func() {
			defer s.streams.leave()
			s.serveStream(e, m, received)
		})
	}
}

func (s *Server) serveStream(e *endpoint, m *nats.Msg, received time.Time) {
	ctx, budget, ok := s.accept(e, m)
	if !ok {
		return
	}
	id := metadata.CallFrom(ctx).RequestID
	if kind := m.Header.Get(protocol.HeaderStream); kind != protocol.FrameOpen {
		s.respond(ctx, e, m, protocol.ErrorResponse(id, status.New(status.InvalidArgument, "invalid "+protocol.HeaderStream)))
		return
	}
	params, err := protocol.ReadStreamParams(m.Header)
	if err != nil {
		s.respond(ctx, e, m, protocol.ErrorResponse(id, status.New(status.InvalidArgument, err.Error())))
		return
	}
	req := e.newRequest()
	if err := proto.Unmarshal(m.Data, req); err != nil {
		s.respond(ctx, e, m, protocol.ErrorResponse(id, status.Wrap(status.InvalidArgument, err, "cannot decode the request as "+string(req.ProtoReflect().Descriptor().FullName()))))
		return
	}
	if budget == 0 || e.cfg.Timeout > 0 && e.cfg.Timeout < budget {
		budget = e.cfg.Timeout
	}
	if budget > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, received.Add(budget))
		defer cancel()
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	st := &serverStream{
		nc: s.nc, id: metadata.NewID(), inbox: m.Reply, request: id, params: params,
		ctx: ctx, cancel: cancel, draining: s.streams.draining,
		wake: make(chan struct{}, 1), lastSeen: time.Now(),
	}
	s.streams.add(st)
	defer s.streams.remove(st)
	if err := st.accept(s.streams.control + "." + st.id); err != nil {
		s.report(ctx, e, fmt.Errorf("accept stream: %w", err))
		return
	}
	stop := make(chan struct{})
	var monitor sync.WaitGroup
	monitor.Go(func() { st.monitor(stop) })
	err = e.open(ctx, req, st)
	close(stop)
	monitor.Wait()

	if cause := context.Cause(ctx); errors.Is(cause, errClientCanceled) || errors.Is(cause, errClientLost) {
		return // nobody is listening
	}
	var final *status.Error
	if err != nil {
		final = s.public(ctx, e, err)
	}
	if err := st.end(final); err != nil {
		s.report(ctx, e, fmt.Errorf("end stream: %w", err))
	}
}

func (st *serverStream) accept(control string) error {
	h := nats.Header{protocol.HeaderRequestID: {st.request}, protocol.HeaderStreamControl: {control}}
	st.params.Write(h)
	protocol.MarkFrame(h, protocol.FrameAccept, st.id, 0)
	return st.nc.PublishMsg(&nats.Msg{Subject: st.inbox, Header: h})
}

// Draining implements middleware.ServerStream.
func (st *serverStream) Draining() <-chan struct{} { return st.draining }

// Send implements middleware.ServerStream.
func (st *serverStream) Send(m proto.Message) error {
	if m == nil || !m.ProtoReflect().IsValid() {
		return status.New(status.Internal, "handler sent a nil message")
	}
	body, err := proto.Marshal(m)
	if err != nil {
		return status.Wrap(status.Internal, err, "cannot encode a stream message")
	}
	if limit := st.nc.MaxPayload(); limit > 0 && int64(len(body)+512) > limit {
		return status.New(status.ResourceExhausted, "stream message is larger than the server's max_payload")
	}
	for {
		if err := st.err(); err != nil {
			return err
		}
		st.mu.Lock()
		if st.ended {
			st.mu.Unlock()
			return status.New(status.Internal, "Send was called after the end of the stream")
		}
		if st.sent-st.acked < st.params.Window {
			// Publishing under the lock keeps the frames in order.
			err := st.publish(protocol.FrameData, st.sent+1, &nats.Msg{Header: nats.Header{}, Data: body})
			if err == nil {
				st.sent++
			}
			st.mu.Unlock()
			if err != nil {
				return status.Wrap(status.Unavailable, err, "stream message could not be sent")
			}
			return nil
		}
		st.mu.Unlock()
		select {
		case <-st.wake:
		case <-st.ctx.Done():
		}
	}
}

func (st *serverStream) err() error {
	if st.ctx.Err() == nil {
		return nil
	}
	cause := context.Cause(st.ctx)
	var se *status.Error
	if errors.As(cause, &se) {
		return se
	}
	return status.Wrap(status.CodeOf(cause), cause, "the stream has ended")
}

// publish needs st.mu.
func (st *serverStream) publish(kind string, seq uint64, m *nats.Msg) error {
	m.Subject = st.inbox
	protocol.MarkFrame(m.Header, kind, st.id, seq)
	st.quiet = false
	return st.nc.PublishMsg(m)
}

// end sends the final frame once. A nil error means success.
func (st *serverStream) end(e *status.Error) error {
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.ended {
		return nil
	}
	st.ended = true
	m := protocol.SuccessResponse(st.request, nil)
	if e != nil {
		m = protocol.ErrorResponse(st.request, e)
	}
	err := st.publish(protocol.FrameEnd, st.sent, m)
	if errors.Is(err, nats.ErrMaxPayload) { // oversized error details
		m.Data = nil
		err = st.publish(protocol.FrameEnd, st.sent, m)
	}
	return err
}

// monitor sends heartbeats and ends the stream when the client has vanished.
func (st *serverStream) monitor(stop <-chan struct{}) {
	t := time.NewTicker(st.params.Idle / 3)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-st.ctx.Done():
			return
		case now := <-t.C:
			st.mu.Lock()
			lost := now.Sub(st.lastSeen) > st.params.Idle
			if !lost && !st.ended && st.quiet {
				_ = st.publish(protocol.FrameHeartbeat, st.sent, &nats.Msg{Header: nats.Header{}})
			}
			st.quiet = true
			st.mu.Unlock()
			if lost {
				st.cancel(errClientLost)
				return
			}
		}
	}
}

// receive handles a frame of the client.
func (st *serverStream) receive(m *nats.Msg) {
	st.mu.Lock()
	st.lastSeen = time.Now()
	st.mu.Unlock()
	switch m.Header.Get(protocol.HeaderStream) {
	case protocol.FrameCancel:
		st.cancel(errClientCanceled)
	case protocol.FrameAck:
		n, err := protocol.ReadSeq(m.Header)
		if err != nil {
			return
		}
		st.mu.Lock()
		if n > st.acked && n <= st.sent {
			st.acked = n
		}
		st.mu.Unlock()
		select {
		case st.wake <- struct{}{}:
		default:
		}
	}
}
