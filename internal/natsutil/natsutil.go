// Package natsutil contains subscription helpers shared by the runtimes.
package natsutil

import (
	"context"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
)

// Flush waits until the server has processed everything sent so far.
func Flush(ctx context.Context, nc *nats.Conn) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return nc.FlushWithContext(ctx)
}

// Subs is a set of subscriptions with a common lifetime.
type Subs struct {
	nc     *nats.Conn
	subs   []*nats.Subscription
	closed []chan struct{}
}

// Add creates a subscription. An empty queue means a plain subscription.
func (s *Subs) Add(nc *nats.Conn, subject, queue string, h nats.MsgHandler) error {
	var (
		sub *nats.Subscription
		err error
	)
	if queue == "" {
		sub, err = nc.Subscribe(subject, h)
	} else {
		sub, err = nc.QueueSubscribe(subject, queue, h)
	}
	if err != nil {
		return err
	}
	s.nc = nc
	done := make(chan struct{})
	closeOnce := sync.OnceFunc(func() { close(done) })
	sub.SetClosedHandler(func(string) { closeOnce() })
	s.subs = append(s.subs, sub)
	s.closed = append(s.closed, done)
	return nil
}

// Unsubscribe drops all subscriptions without waiting.
func (s *Subs) Unsubscribe() {
	for _, sub := range s.subs {
		_ = sub.Unsubscribe()
	}
}

// Drain stops new deliveries and waits until the callbacks for messages that
// have already arrived return. When ctx ends first, the rest is dropped.
func (s *Subs) Drain(ctx context.Context) error {
	wait := s.closed[:0:0]
	for i, sub := range s.subs {
		// Draining needs the server. Without a connection nothing new can
		// arrive and there is nothing to wait for.
		if s.nc.IsConnected() && sub.Drain() == nil {
			wait = append(wait, s.closed[i])
		} else {
			_ = sub.Unsubscribe()
		}
	}
	for _, c := range wait {
		select {
		case <-c:
		case <-ctx.Done():
			s.Unsubscribe()
			return ctx.Err()
		}
	}
	return nil
}

// Wait waits for wg until ctx ends.
func Wait(ctx context.Context, wg *sync.WaitGroup) error {
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Limit sets the pending limits of the subscription added last.
func (s *Subs) Limit(msgs, bytes int) error {
	return s.subs[len(s.subs)-1].SetPendingLimits(msgs, bytes)
}

// Redact removes the credentials of a server list from text.
func Redact(text, rawURL string) string {
	for part := range strings.SplitSeq(rawURL, ",") {
		part = strings.TrimSpace(part)
		if _, rest, ok := strings.Cut(part, "://"); ok && strings.Contains(rest, "@") {
			info := rest[:strings.LastIndex(rest, "@")]
			text = strings.ReplaceAll(text, info, "***")
			if u, err := url.Parse(part); err == nil && u.User != nil {
				if p, set := u.User.Password(); set && p != "" {
					text = strings.ReplaceAll(text, p, "***")
				}
			}
		}
	}
	return text
}
