package jetstream

import (
	"context"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/reisei231/protonats/config"
	"github.com/reisei231/protonats/internal/protocol"
	"github.com/reisei231/protonats/internal/subject"
	"github.com/reisei231/protonats/metadata"
	"github.com/reisei231/protonats/middleware"
)

// Publisher publishes to one subject, or to subjects built from the event, and
// waits for the stream's confirmation. Generated publishers wrap it. It is safe
// for concurrent use.
type Publisher struct {
	js       jetstream.JetStream
	subject  string
	template *subject.Template // nil for a literal subject
	stream   string
	timeout  time.Duration
	chain    []middleware.Publisher
}

// PublisherOption configures a Publisher.
type PublisherOption func(*Publisher)

// WithPublishTimeout limits one Publish call. An earlier context deadline still
// applies.
func WithPublishTimeout(d time.Duration) PublisherOption {
	return func(p *Publisher) { p.timeout = d }
}

// WithExpectedStream replaces the stream that has to store the event. An empty
// name disables the check.
func WithExpectedStream(name string) PublisherOption {
	return func(p *Publisher) { p.stream = name }
}

// WithPublisherMiddleware appends publisher middleware.
func WithPublisherMiddleware(m ...middleware.Publisher) PublisherOption {
	return func(p *Publisher) { p.chain = append(p.chain, m...) }
}

// NewPublisher is called by generated code.
//
// subj may refer to fields of the event, as in "orders.{tenant_id}.created".
func NewPublisher(js jetstream.JetStream, stream, subj string, opts ...PublisherOption) *Publisher {
	p := &Publisher{js: js, stream: stream, subject: subj, timeout: config.DefaultPublishTimeout}
	if subject.IsTemplate(subj) {
		p.template, _ = subject.ParseTemplate(subj) // when invalid, Publish refuses the literal
	}
	for _, o := range opts {
		o(p)
	}
	return p
}

// subjectFor returns the subject Publish uses for m.
func (p *Publisher) subjectFor(m proto.Message) (string, error) {
	if p.template == nil {
		return p.subject, nil
	}
	return p.template.Expand(m)
}

// PublishOption changes one Publish call.
type PublishOption func(*publishOptions)

type publishOptions struct {
	id     string
	header nats.Header
}

// WithMessageID sets the ID used by the stream to drop duplicates within its
// duplicate window. Use a stable business key to make retries of Publish safe.
// By default every call gets a random ID.
func WithMessageID(id string) PublishOption {
	return func(o *publishOptions) { o.id = id }
}

// WithHeader adds a header. Names starting with "Nats-" and "Protonats-" are
// reserved.
func WithHeader(key, value string) PublishOption {
	return func(o *publishOptions) { o.header.Add(key, value) }
}

// Publish stores m in the stream. A nil error means that the stream has
// confirmed the event. After a timeout the event may or may not be stored.
func (p *Publisher) Publish(ctx context.Context, m proto.Message, opts ...PublishOption) (*jetstream.PubAck, error) {
	o := publishOptions{id: metadata.NewID(), header: nats.Header{}}
	for _, f := range opts {
		f(&o)
	}
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	subj, err := p.subjectFor(m)
	if err != nil {
		return nil, fmt.Errorf("protonats: publish to %s: %w", p.subject, err)
	}
	var ack *jetstream.PubAck
	err = middleware.ChainPublisher(p.chain, func(ctx context.Context, pub *middleware.Publication) (err error) {
		ack, err = p.publish(ctx, pub, o.id)
		return err
	})(ctx, &middleware.Publication{Subject: subj, Template: p.subject, Message: m, Header: o.header})
	if err != nil {
		return nil, fmt.Errorf("protonats: publish to %s: %w", p.subject, err)
	}
	return ack, nil
}

func (p *Publisher) publish(ctx context.Context, pub *middleware.Publication, id string) (*jetstream.PubAck, error) {
	if err := subject.ValidateLiteral(pub.Subject); err != nil {
		return nil, err
	}
	h, err := protocol.UserHeader(pub.Header)
	if err != nil {
		return nil, err
	}
	if err := protocol.EventHeader(ctx, h, metadata.NewID(), pub.Message); err != nil {
		return nil, err
	}
	body, err := proto.Marshal(pub.Message)
	if err != nil {
		return nil, fmt.Errorf("encode event: %w", err)
	}
	opts := []jetstream.PublishOpt{jetstream.WithMsgID(id)}
	if p.stream != "" {
		opts = append(opts, jetstream.WithExpectStream(p.stream))
	}
	return p.js.PublishMsg(ctx, &nats.Msg{Subject: pub.Subject, Header: h, Data: body}, opts...)
}
