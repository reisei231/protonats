// Package topology describes JetStream resources and compares or applies them.
//
// A Plan can be built and inspected without a connection. Resources in a plan
// are either managed (owned by the application) or external (only required to
// exist). Protonats never deletes or recreates a resource.
package topology

import (
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/reisei231/protonats/config"
	"github.com/reisei231/protonats/internal/subject"
)

// Mode says what happens to resources at startup.
type Mode int

const (
	// Manual uses prepared resources as they are. It is the default.
	Manual Mode = iota
	// Validate compares and fails on a difference, without changing anything.
	Validate
	// Auto creates missing managed resources and applies safe changes.
	Auto
)

// String returns the name used in configuration.
func (m Mode) String() string {
	switch m {
	case Manual:
		return "manual"
	case Validate:
		return "validate"
	case Auto:
		return "auto"
	}
	return fmt.Sprintf("Mode(%d)", int(m))
}

// ParseMode parses the name used in configuration.
func ParseMode(s string) (Mode, error) {
	for _, m := range []Mode{Manual, Validate, Auto} {
		if s == m.String() {
			return m, nil
		}
	}
	return Manual, fmt.Errorf("unknown topology mode %q, want auto, validate or manual", s)
}

// StreamSpec declares a stream. Nil fields are not managed: a new stream gets
// the default, an existing stream keeps its value.
type StreamSpec struct {
	Name            string
	Subjects        []string
	Description     *string
	Retention       *jetstream.RetentionPolicy
	Storage         *jetstream.StorageType
	Replicas        *int
	MaxAge          *time.Duration
	MaxBytes        *int64
	MaxMsgs         *int64
	Discard         *jetstream.DiscardPolicy
	DuplicateWindow *time.Duration
}

// Config returns the configuration of a new stream. Unset fields are: limits
// retention, file storage, one replica, no limits, discard old.
func (s StreamSpec) Config() jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name:        s.Name,
		Subjects:    slices.Clone(s.Subjects),
		Description: config.Or(s.Description, ""),
		Retention:   config.Or(s.Retention, jetstream.LimitsPolicy),
		Storage:     config.Or(s.Storage, jetstream.FileStorage),
		Replicas:    config.Or(s.Replicas, 1),
		MaxAge:      config.Or(s.MaxAge, 0),
		MaxBytes:    unlimited(config.Or(s.MaxBytes, -1)),
		MaxMsgs:     unlimited(config.Or(s.MaxMsgs, -1)),
		Discard:     config.Or(s.Discard, jetstream.DiscardOld),
		Duplicates:  config.Or(s.DuplicateWindow, 0),
	}
}

// unlimited maps the server's two spellings of "no limit" to one.
func unlimited(n int64) int64 {
	if n <= 0 {
		return -1
	}
	return n
}

// Validate checks the declaration without a connection.
func (s StreamSpec) Validate() error {
	errs := []error{subject.ValidateName("stream", s.Name)}
	if len(s.Subjects) == 0 {
		errs = append(errs, errors.New("subjects are required"))
	}
	for i, a := range s.Subjects {
		errs = append(errs, subject.Validate(a))
		for _, b := range s.Subjects[:i] {
			if subject.Overlap(a, b) {
				errs = append(errs, fmt.Errorf("subjects %q and %q overlap", b, a))
			}
		}
	}
	if n := config.Or(s.Replicas, 1); n < 1 || n > 5 {
		errs = append(errs, errors.New("replicas must be between 1 and 5"))
	}
	age, window := config.Or(s.MaxAge, 0), config.Or(s.DuplicateWindow, 0)
	if age != 0 && age < 100*time.Millisecond {
		errs = append(errs, errors.New("max_age must be 0 or at least 100ms"))
	}
	if window < 0 || window != 0 && window < 100*time.Millisecond {
		errs = append(errs, errors.New("duplicate_window must be 0 or at least 100ms"))
	}
	if age > 0 && window > age {
		errs = append(errs, errors.New("duplicate_window must not exceed max_age"))
	}
	for name, v := range map[string]*int64{"max_bytes": s.MaxBytes, "max_msgs": s.MaxMsgs} {
		if v != nil && *v < -1 {
			errs = append(errs, fmt.Errorf("%s must be -1 (unlimited) or not negative", name))
		}
	}
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("stream %s: %w", s.Name, err)
	}
	return nil
}

// ConsumerSpec declares a durable pull consumer with explicit acks. Nil
// fields follow the rules of StreamSpec.
type ConsumerSpec struct {
	Stream         string
	Durable        string
	FilterSubjects []string
	DeliverPolicy  *jetstream.DeliverPolicy
	AckWait        *time.Duration
	MaxDeliver     *int
	MaxAckPending  *int
	Backoff        []time.Duration
}

// Config returns the configuration of a new consumer.
func (c ConsumerSpec) Config() jetstream.ConsumerConfig {
	out := jetstream.ConsumerConfig{
		Durable:       c.Durable,
		AckPolicy:     jetstream.AckExplicitPolicy,
		DeliverPolicy: config.Or(c.DeliverPolicy, jetstream.DeliverAllPolicy),
		AckWait:       config.Or(c.AckWait, config.DefaultAckWait),
		MaxDeliver:    config.Or(c.MaxDeliver, config.DefaultMaxDeliver),
		MaxAckPending: config.Or(c.MaxAckPending, config.DefaultMaxAckPending),
		BackOff:       slices.Clone(c.Backoff),
	}
	if len(c.Backoff) > 0 {
		out.AckWait = c.Backoff[0] // the server does the same
	}
	if len(c.FilterSubjects) == 1 {
		out.FilterSubject = c.FilterSubjects[0]
	} else {
		out.FilterSubjects = slices.Clone(c.FilterSubjects)
	}
	return out
}

// Validate checks the declaration without a connection.
func (c ConsumerSpec) Validate() error {
	errs := []error{subject.ValidateName("stream", c.Stream), subject.ValidateName("durable", c.Durable)}
	for i, a := range c.FilterSubjects {
		errs = append(errs, subject.Validate(a))
		for _, b := range c.FilterSubjects[:i] {
			if subject.Overlap(a, b) {
				errs = append(errs, fmt.Errorf("filters %q and %q overlap", b, a))
			}
		}
	}
	if config.Or(c.AckWait, time.Second) <= 0 {
		errs = append(errs, errors.New("ack_wait must be positive"))
	}
	if c.AckWait != nil && len(c.Backoff) > 0 {
		errs = append(errs, errors.New("ack_wait and backoff are mutually exclusive: the server replaces ack_wait with backoff"))
	}
	for _, d := range c.Backoff {
		if d <= 0 {
			errs = append(errs, errors.New("backoff intervals must be positive"))
		}
	}
	deliver := config.Or(c.MaxDeliver, config.DefaultMaxDeliver)
	if deliver == 0 || deliver < -1 {
		errs = append(errs, errors.New("max_deliver must be -1 (unlimited) or positive"))
	}
	if deliver > 0 && len(c.Backoff) > deliver {
		errs = append(errs, errors.New("backoff must not have more entries than max_deliver"))
	}
	if n := config.Or(c.MaxAckPending, 1); n == 0 || n < -1 {
		errs = append(errs, errors.New("max_ack_pending must be -1 (unlimited) or positive"))
	}
	return errors.Join(errs...)
}

// BucketSpec declares a key-value bucket used by the runtime itself.
type BucketSpec struct {
	Name     string
	TTL      time.Duration
	Replicas int
}

// ExternalStream is a stream owned by somebody else.
type ExternalStream struct {
	Name string
	// Subjects that the stream has to capture.
	Subjects []string
}

// Plan is a set of resources needed by an application.
type Plan struct {
	Streams   []StreamSpec
	Consumers []ConsumerSpec
	Buckets   []BucketSpec
	External  []ExternalStream
}

// Registrar accepts plans. *protonats.App implements it.
type Registrar interface {
	RegisterTopology(Plan)
}

// Merge combines plans. Equal declarations are collapsed and an external
// reference to a managed stream becomes a check against its declaration.
// Conflicting declarations are an error.
func Merge(plans ...Plan) (Plan, error) {
	var (
		out     Plan
		errs    []error
		streams = map[string]StreamSpec{}
		durable = map[string]bool{}
		buckets = map[string]BucketSpec{}
		ext     = map[string][]string{}
	)
	for _, p := range plans {
		for _, s := range p.Streams {
			if err := s.Validate(); err != nil {
				errs = append(errs, err)
				continue
			}
			if old, ok := streams[s.Name]; ok {
				if !sameStream(old, s) {
					errs = append(errs, fmt.Errorf("stream %s is declared twice with different settings", s.Name))
				}
				continue
			}
			for _, other := range out.Streams {
				if a, b, ok := overlap(other.Subjects, s.Subjects); ok {
					errs = append(errs, fmt.Errorf("streams %s and %s capture overlapping subjects %q and %q", other.Name, s.Name, a, b))
				}
			}
			streams[s.Name] = s
			out.Streams = append(out.Streams, s)
		}
		for _, c := range p.Consumers {
			if err := c.Validate(); err != nil {
				errs = append(errs, fmt.Errorf("consumer %s/%s: %w", c.Stream, c.Durable, err))
				continue
			}
			key := c.Stream + "/" + c.Durable
			if durable[key] {
				errs = append(errs, fmt.Errorf("durable %q is used by two consumers of stream %s", c.Durable, c.Stream))
				continue
			}
			durable[key] = true
			out.Consumers = append(out.Consumers, c)
			ext[c.Stream] = append(ext[c.Stream], c.FilterSubjects...)
		}
		for _, b := range p.Buckets {
			if old, ok := buckets[b.Name]; ok {
				if old != b {
					errs = append(errs, fmt.Errorf("bucket %s is declared twice with different settings", b.Name))
				}
				continue
			}
			buckets[b.Name] = b
			out.Buckets = append(out.Buckets, b)
		}
		for _, e := range p.External {
			ext[e.Name] = append(ext[e.Name], e.Subjects...)
		}
	}
	for name, need := range ext {
		if s, ok := streams[name]; ok {
			for _, sub := range need {
				if !subject.CoveredBy(s.Subjects, sub) {
					errs = append(errs, fmt.Errorf("stream %s does not capture %q", name, sub))
				}
			}
			continue
		}
		slices.Sort(need)
		out.External = append(out.External, ExternalStream{Name: name, Subjects: slices.Compact(need)})
	}
	sort.Slice(out.Streams, func(i, j int) bool { return out.Streams[i].Name < out.Streams[j].Name })
	sort.Slice(out.External, func(i, j int) bool { return out.External[i].Name < out.External[j].Name })
	sort.Slice(out.Buckets, func(i, j int) bool { return out.Buckets[i].Name < out.Buckets[j].Name })
	sort.Slice(out.Consumers, func(i, j int) bool {
		a, b := out.Consumers[i], out.Consumers[j]
		return a.Stream+"/"+a.Durable < b.Stream+"/"+b.Durable
	})
	sort.Slice(errs, func(i, j int) bool { return errs[i].Error() < errs[j].Error() })
	return out, errors.Join(errs...)
}

func sameStream(a, b StreamSpec) bool {
	return len(diffStream(a, b.Config())) == 0 && len(diffStream(b, a.Config())) == 0
}

func overlap(a, b []string) (string, string, bool) {
	for _, x := range a {
		for _, y := range b {
			if subject.Overlap(x, y) {
				return x, y, true
			}
		}
	}
	return "", "", false
}

// String lists the resources, one per line.
func (p Plan) String() string {
	var b strings.Builder
	for _, s := range p.Streams {
		fmt.Fprintf(&b, "managed stream %s: %s\n", s.Name, strings.Join(s.Subjects, ", "))
	}
	for _, e := range p.External {
		fmt.Fprintf(&b, "external stream %s: %s\n", e.Name, strings.Join(e.Subjects, ", "))
	}
	for _, c := range p.Consumers {
		fmt.Fprintf(&b, "managed consumer %s/%s: %s\n", c.Stream, c.Durable, strings.Join(c.FilterSubjects, ", "))
	}
	for _, k := range p.Buckets {
		fmt.Fprintf(&b, "managed bucket %s\n", k.Name)
	}
	return b.String()
}

// Add returns the concatenation of p and q without checking it. Merge and
// Reconcile report conflicts.
func (p Plan) Add(q Plan) Plan {
	return Plan{
		Streams:   slices.Concat(p.Streams, q.Streams),
		Consumers: slices.Concat(p.Consumers, q.Consumers),
		Buckets:   slices.Concat(p.Buckets, q.Buckets),
		External:  slices.Concat(p.External, q.External),
	}
}
