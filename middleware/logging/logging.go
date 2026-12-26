// Package logging logs calls and events with log/slog.
//
// Records contain names, codes and durations, never payloads, metadata or
// header values. Successes are logged at Debug level by default, errors at Warn
// level.
package logging

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/reisei231/protonats/metadata"
	"github.com/reisei231/protonats/middleware"
	"github.com/reisei231/protonats/status"
)

// Logger creates logging middleware.
type Logger struct {
	log     *slog.Logger
	success slog.Level
	failure slog.Level
}

// Option configures a Logger.
type Option func(*Logger)

// WithLevels replaces the levels for successes and errors.
func WithLevels(success, failure slog.Level) Option {
	return func(l *Logger) { l.success, l.failure = success, failure }
}

// New returns middleware that writes to log, or to slog.Default when log is
// nil.
func New(log *slog.Logger, opts ...Option) *Logger {
	l := &Logger{log: log, success: slog.LevelDebug, failure: slog.LevelWarn}
	for _, o := range opts {
		o(l)
	}
	return l
}

func (l *Logger) write(ctx context.Context, msg string, start time.Time, err error, attrs ...slog.Attr) {
	level := l.success
	if err != nil {
		level = l.failure
	}
	log := l.log
	if log == nil {
		log = slog.Default()
	}
	if !log.Enabled(ctx, level) {
		return
	}
	attrs = append(attrs, slog.Duration("duration", time.Since(start)))
	if c := metadata.CallFrom(ctx); c.RequestID != "" {
		attrs = append(attrs, slog.String("request_id", c.RequestID), slog.String("correlation_id", c.CorrelationID))
	}
	if err != nil {
		attrs = append(attrs, slog.String("error", err.Error()))
	}
	log.LogAttrs(ctx, level, msg, attrs...)
}

func rpcAttrs(info middleware.RPCInfo, err error) []slog.Attr {
	return []slog.Attr{slog.String("service", info.Service), slog.String("method", info.Method), slog.String("code", status.CodeOf(err).String())}
}

// UnaryServer logs handled calls.
func (l *Logger) UnaryServer() middleware.UnaryServer {
	return func(ctx context.Context, info middleware.RPCInfo, req proto.Message, next middleware.UnaryHandler) (proto.Message, error) {
		start := time.Now()
		resp, err := next(ctx, req)
		l.write(ctx, "rpc served", start, err, rpcAttrs(info, err)...)
		return resp, err
	}
}

// UnaryClient logs outgoing calls, one record for all attempts.
func (l *Logger) UnaryClient() middleware.UnaryClient {
	return func(ctx context.Context, info middleware.RPCInfo, req proto.Message, next middleware.UnaryHandler) (proto.Message, error) {
		start := time.Now()
		resp, err := next(ctx, req)
		l.write(ctx, "rpc called", start, err, rpcAttrs(info, err)...)
		return resp, err
	}
}

// StreamServer logs served streams when they end.
func (l *Logger) StreamServer() middleware.StreamServer {
	return func(ctx context.Context, info middleware.RPCInfo, req proto.Message, s middleware.ServerStream, next middleware.StreamHandler) error {
		start := time.Now()
		err := next(ctx, req, s)
		l.write(ctx, "stream served", start, err, rpcAttrs(info, err)...)
		return err
	}
}

// StreamClient logs received streams when they end.
func (l *Logger) StreamClient() middleware.StreamClient {
	return func(ctx context.Context, info middleware.RPCInfo, req proto.Message, next middleware.StreamOpener) (middleware.ClientStream, error) {
		start := time.Now()
		done := func(err error) { l.write(ctx, "stream received", start, err, rpcAttrs(info, err)...) }
		s, err := next(ctx, req)
		if err != nil {
			done(err)
			return nil, err
		}
		return &clientStream{ClientStream: s, done: done}, nil
	}
}

type clientStream struct {
	middleware.ClientStream
	once sync.Once
	done func(error)
}

func (s *clientStream) Recv(m proto.Message) error {
	err := s.ClientStream.Recv(m)
	if err != nil {
		s.once.Do(func() {
			if errors.Is(err, io.EOF) {
				s.done(nil)
			} else {
				s.done(err)
			}
		})
	}
	return err
}

func (s *clientStream) Close() {
	s.ClientStream.Close()
	s.once.Do(func() { s.done(nil) })
}

// Publisher logs published events.
func (l *Logger) Publisher() middleware.Publisher {
	return func(ctx context.Context, p *middleware.Publication, next middleware.PublishHandler) error {
		start := time.Now()
		err := next(ctx, p)
		l.write(ctx, "event published", start, err, slog.String("message", string(p.Message.ProtoReflect().Descriptor().FullName())), slog.String("subject", p.Template))
		return err
	}
}

// Consumer logs handled events.
func (l *Logger) Consumer() middleware.Consumer {
	return func(ctx context.Context, d *middleware.Delivery, next middleware.ConsumeHandler) error {
		start := time.Now()
		err := next(ctx, d)
		attrs := []slog.Attr{slog.String("message", string(d.Message.ProtoReflect().Descriptor().FullName()))}
		if d.Service != "" {
			attrs = append(attrs, slog.String("service", d.Service), slog.String("method", d.Method))
		}
		if d.Stream != "" {
			attrs = append(attrs, slog.String("stream", d.Stream), slog.String("durable", d.Durable),
				slog.Uint64("sequence", d.StreamSequence), slog.Uint64("delivery", d.NumDelivered))
		}
		l.write(ctx, "event handled", start, err, attrs...)
		return err
	}
}
