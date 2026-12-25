package generator

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"time"

	"google.golang.org/protobuf/compiler/protogen"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/reisei231/protonats/config"
	"github.com/reisei231/protonats/internal/subject"
	pnjs "github.com/reisei231/protonats/jetstream"
	protonatsv1 "github.com/reisei231/protonats/proto/protonats/v1"
	"github.com/reisei231/protonats/topology"
)

// Contract is the model shared by the code generator, the AsyncAPI generator
// and the command line tool.
type Contract struct {
	files   []*fileModel
	builder *builder
}

// Load checks the options of the files to generate and builds their model.
func Load(p *protogen.Plugin) (*Contract, error) {
	b := &builder{plugin: p, streams: map[string]streamModel{}}
	c := &Contract{files: b.build(), builder: b}
	if len(b.errs) > 0 {
		return nil, errors.Join(b.errs...)
	}
	return c, nil
}

// Plan returns the resources of all files. r may add YAML and ENV settings.
func (c *Contract) Plan(r *config.Resolver) (topology.Plan, error) {
	sub := pnjs.NewSubscriber(nil, pnjs.WithConfig(r))
	var managed topology.Plan
	for _, f := range c.files {
		for _, s := range f.streams {
			managed.Streams = append(managed.Streams, s.spec)
		}
		for _, s := range f.services {
			for _, m := range s.consumers {
				if m.js != nil {
					sub.RegisterConsumer(pnjs.Consumer{Descriptor: *m.js})
				}
			}
		}
	}
	p, err := sub.Plan()
	if err != nil {
		return p, err
	}
	return topology.Merge(p, managed)
}

// CheckConfig validates the settings of r for every service of the contract.
func (c *Contract) CheckConfig(r *config.Resolver) error {
	known := config.Known{}
	var errs []error
	report := func(d protoreflect.Descriptor, err error) {
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", d.FullName(), err))
		}
	}
	for _, f := range c.files {
		for _, s := range f.services {
			for _, m := range s.rpcs {
				known.AddMethod(m.desc.Service, m.desc.Name)
				resolve := r.Method
				if m.desc.ServerStreaming {
					resolve = r.StreamMethod
				}
				set, err := resolve(m.desc.Service, m.desc.Name, m.desc.Settings)
				if err == nil {
					_, err = m.desc.Effective(set)
				}
				report(m.method.Desc, err)
			}
			for _, m := range s.consumers {
				known.AddConsumer(string(s.svc.Desc.FullName()), string(m.method.Desc.Name()))
				if m.core != nil {
					set, err := r.Consumer(m.core.Service, m.core.Method, true, m.core.Settings)
					if err == nil {
						_, err = m.core.Effective(set)
					}
					report(m.method.Desc, err)
				}
			}
		}
	}
	_, err := c.Plan(r)
	_, global := r.Global()
	return errors.Join(append([]error{r.Check(known), global, err}, errs...)...)
}

// The types below are the JSON form of a contract. Durations use Go syntax.

// Summary describes a contract with library defaults applied.
type Summary struct {
	Services []ServiceSummary `json:"services,omitempty"`
	Events   []EventSummary   `json:"events,omitempty"`
	Topology TopologySummary  `json:"topology"`
}

// ServiceSummary describes the methods of a service by role.
type ServiceSummary struct {
	Name      string            `json:"name"`
	Methods   []MethodSummary   `json:"methods,omitempty"`
	Consumers []ConsumerSummary `json:"consumers,omitempty"`
}

// MethodSummary describes an RPC method.
type MethodSummary struct {
	Name            string `json:"name"`
	Subject         string `json:"subject"`
	Request         string `json:"request"`
	Response        string `json:"response"`
	ServerStreaming bool   `json:"server_streaming,omitempty"`
	QueueGroup      string `json:"queue_group,omitempty"`
	Timeout         string `json:"timeout,omitempty"`
	Idempotent      bool   `json:"idempotent,omitempty"`
	MaxAttempts     int    `json:"max_attempts,omitempty"`
	StreamWindow    int    `json:"stream_window,omitempty"`
	IdleTimeout     string `json:"idle_timeout,omitempty"`
}

// EventSummary describes an event message.
type EventSummary struct {
	Message    string   `json:"message"`
	Transport  string   `json:"transport"`
	Stream     string   `json:"stream,omitempty"`
	Subject    string   `json:"subject"`
	Pattern    string   `json:"pattern,omitempty"`
	Parameters []string `json:"parameters,omitempty"`
}

// ConsumerSummary describes an event consumer and its delivery policy.
type ConsumerSummary struct {
	Name                  string   `json:"name"`
	Message               string   `json:"message"`
	Transport             string   `json:"transport"`
	Subjects              []string `json:"subjects"`
	QueueGroup            string   `json:"queue_group,omitempty"`
	Concurrency           int      `json:"concurrency"`
	Stream                string   `json:"stream,omitempty"`
	Durable               string   `json:"durable,omitempty"`
	Acknowledgement       string   `json:"acknowledgement,omitempty"`
	MaxProcessingAttempts int      `json:"max_processing_attempts,omitempty"`
	DeadLetterStream      string   `json:"dead_letter_stream,omitempty"`
	DeadLetterSubject     string   `json:"dead_letter_subject,omitempty"`
}

// TopologySummary is the content of topology.json.
type TopologySummary struct {
	Streams         []StreamJSON   `json:"streams,omitempty"`
	Consumers       []ConsumerJSON `json:"consumers,omitempty"`
	Buckets         []BucketJSON   `json:"buckets,omitempty"`
	ExternalStreams []ExternalJSON `json:"external_streams,omitempty"`
}

// StreamJSON is the configuration of a new stream.
type StreamJSON struct {
	Name            string   `json:"name"`
	Subjects        []string `json:"subjects"`
	Description     string   `json:"description,omitempty"`
	Retention       string   `json:"retention"`
	Storage         string   `json:"storage"`
	Replicas        int      `json:"replicas"`
	MaxAge          string   `json:"max_age"`
	MaxBytes        int64    `json:"max_bytes"`
	MaxMsgs         int64    `json:"max_msgs"`
	Discard         string   `json:"discard"`
	DuplicateWindow string   `json:"duplicate_window,omitempty"`
}

// ConsumerJSON is the configuration of a new consumer.
type ConsumerJSON struct {
	Stream         string   `json:"stream"`
	Durable        string   `json:"durable"`
	FilterSubjects []string `json:"filter_subjects,omitempty"`
	DeliverPolicy  string   `json:"deliver_policy"`
	AckPolicy      string   `json:"ack_policy"`
	AckWait        string   `json:"ack_wait"`
	MaxDeliver     int      `json:"max_deliver"`
	MaxAckPending  int      `json:"max_ack_pending"`
	Backoff        []string `json:"backoff,omitempty"`
}

// BucketJSON is a key-value bucket used by the runtime.
type BucketJSON struct {
	Name     string `json:"name"`
	TTL      string `json:"ttl"`
	Replicas int    `json:"replicas"`
}

// ExternalJSON is a stream that somebody else operates.
type ExternalJSON struct {
	Name     string   `json:"name"`
	Subjects []string `json:"subjects,omitempty"`
}

func duration(d time.Duration) string {
	if d == 0 {
		return ""
	}
	return d.String()
}

func policy(v json.Marshaler) string {
	b, err := v.MarshalJSON()
	var s string
	if err != nil || json.Unmarshal(b, &s) != nil {
		return "unknown"
	}
	return s
}

// SummarizeTopology converts a plan. Defaults of new resources are filled in.
func SummarizeTopology(p topology.Plan) TopologySummary {
	var out TopologySummary
	for _, s := range p.Streams {
		c := s.Config()
		out.Streams = append(out.Streams, StreamJSON{
			Name: c.Name, Subjects: c.Subjects, Description: c.Description,
			Retention: policy(c.Retention), Storage: policy(c.Storage), Replicas: c.Replicas,
			MaxAge: c.MaxAge.String(), MaxBytes: c.MaxBytes, MaxMsgs: c.MaxMsgs,
			Discard: policy(c.Discard), DuplicateWindow: duration(c.Duplicates),
		})
	}
	for _, s := range p.Consumers {
		c := s.Config()
		j := ConsumerJSON{
			Stream: s.Stream, Durable: c.Durable, FilterSubjects: s.FilterSubjects,
			DeliverPolicy: policy(c.DeliverPolicy), AckPolicy: policy(c.AckPolicy),
			AckWait: c.AckWait.String(), MaxDeliver: c.MaxDeliver, MaxAckPending: c.MaxAckPending,
		}
		for _, d := range c.BackOff {
			j.Backoff = append(j.Backoff, d.String())
		}
		out.Consumers = append(out.Consumers, j)
	}
	for _, b := range p.Buckets {
		out.Buckets = append(out.Buckets, BucketJSON{Name: b.Name, TTL: b.TTL.String(), Replicas: max(1, b.Replicas)})
	}
	for _, e := range p.External {
		out.ExternalStreams = append(out.ExternalStreams, ExternalJSON{Name: e.Name, Subjects: e.Subjects})
	}
	return out
}

// WriteJSON writes v indented and without HTML escapes, so that subjects stay
// readable.
func WriteJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func transportName(js bool) string {
	if js {
		return "jetstream"
	}
	return "core"
}

// Summary returns the JSON form of the contract. It fails when consumers of
// different files need the same resource with different settings.
func (c *Contract) Summary() (Summary, error) {
	var out Summary
	for _, f := range c.files {
		for _, e := range f.events {
			out.Events = append(out.Events, summarizeEvent(e))
		}
		for _, s := range f.services {
			j := ServiceSummary{Name: string(s.svc.Desc.FullName())}
			for _, m := range s.rpcs {
				j.Methods = append(j.Methods, summarizeMethod(m))
			}
			for _, m := range s.consumers {
				j.Consumers = append(j.Consumers, summarizeConsumer(m))
			}
			if len(j.Methods)+len(j.Consumers) > 0 {
				out.Services = append(out.Services, j)
			}
		}
	}
	sort.Slice(out.Services, func(i, j int) bool { return out.Services[i].Name < out.Services[j].Name })
	sort.Slice(out.Events, func(i, j int) bool { return out.Events[i].Message < out.Events[j].Message })
	p, err := c.Plan(nil)
	out.Topology = SummarizeTopology(p)
	return out, err
}

func summarizeEvent(e eventModel) EventSummary {
	j := EventSummary{
		Message: string(e.msg.Desc.FullName()), Stream: e.stream, Subject: e.subject,
		Transport: transportName(e.transport == protonatsv1.Transport_JETSTREAM),
	}
	if e.pattern != e.subject {
		t, _ := subject.ParseTemplate(e.subject) // checked by the builder
		j.Pattern, j.Parameters = e.pattern, t.Parameters()
	}
	return j
}

func summarizeMethod(m rpcModel) MethodSummary {
	cfg, _ := m.desc.Effective(m.desc.Settings) // checked by the builder
	return MethodSummary{
		Name: m.desc.Name, Subject: m.desc.Subject,
		Request: string(m.method.Input.Desc.FullName()), Response: string(m.method.Output.Desc.FullName()),
		ServerStreaming: m.desc.ServerStreaming, QueueGroup: cfg.QueueGroup, Timeout: duration(cfg.Timeout),
		Idempotent: m.desc.Idempotent, MaxAttempts: cfg.MaxAttempts,
		StreamWindow: cfg.StreamWindow, IdleTimeout: duration(cfg.IdleTimeout),
	}
}

func summarizeConsumer(m consumerModel) ConsumerSummary {
	j := ConsumerSummary{Name: string(m.method.Desc.Name()), Message: string(m.method.Input.Desc.FullName()), Transport: transportName(m.js != nil)}
	if d := m.core; d != nil {
		cfg, _ := d.Effective(d.Settings)
		j.Subjects, j.QueueGroup, j.Concurrency = []string{d.Subject}, cfg.QueueGroup, cfg.Concurrency
		return j
	}
	d := m.js
	_, cfg, _ := d.Effective(d.Settings)
	j.Subjects, j.Stream, j.Durable, j.Concurrency = d.FilterSubjects, d.Stream, d.Durable, cfg.Concurrency
	j.MaxProcessingAttempts = cfg.MaxProcessingAttempts
	j.Acknowledgement = "automatic"
	if d.Manual {
		j.Acknowledgement = "manual"
	}
	if d.DeadLetter != nil {
		j.DeadLetterStream, j.DeadLetterSubject = d.DeadLetter.Stream, d.DeadLetter.Subject
	}
	return j
}
