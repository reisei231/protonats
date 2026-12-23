package topology

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/reisei231/protonats/internal/subject"
)

// Action is what a difference requires.
type Action string

// Actions.
const (
	Create  Action = "create"  // a managed resource is missing
	Update  Action = "update"  // a managed resource differs
	Missing Action = "missing" // an external stream or a needed subject is absent
)

// Change is a difference in one field.
type Change struct {
	Field string
	Have  string
	Want  string
	// Unsafe is empty when Auto may apply the change; otherwise it says why
	// not.
	Unsafe string
	// Immutable changes cannot be applied at all: the server refuses them.
	Immutable bool
}

// Item is one resource that differs from the plan.
type Item struct {
	// Kind is stream, consumer or bucket.
	Kind string
	// Name is the resource name; stream/durable for a consumer.
	Name string
	// External is true for resources the application does not own.
	External bool
	Action   Action
	Changes  []Change
}

// Diff lists differences. An empty Diff means the server matches the plan.
type Diff struct {
	Items []Item
}

// Empty reports whether there are no differences.
func (d Diff) Empty() bool { return len(d.Items) == 0 }

// String formats the differences for people.
func (d Diff) String() string {
	var b strings.Builder
	for _, it := range d.Items {
		owner := "managed"
		if it.External {
			owner = "external"
		}
		fmt.Fprintf(&b, "%s %s %s %s\n", it.Action, owner, it.Kind, it.Name)
		for _, c := range it.Changes {
			fmt.Fprintf(&b, "  %s: %s -> %s", c.Field, c.Have, c.Want)
			if c.Unsafe != "" {
				fmt.Fprintf(&b, " (unsafe: %s)", c.Unsafe)
			}
			b.WriteByte('\n')
		}
	}
	return b.String()
}

// Error reports differences that were not, or could not be, applied.
type Error struct {
	Reason string
	Diff   Diff
}

// Error implements error.
func (e *Error) Error() string {
	s := "protonats/topology: " + e.Reason + ":\n" + strings.TrimRight(e.Diff.String(), "\n")
	for _, it := range e.Diff.Items {
		if it.Action == Missing {
			return s + "\nexternal streams are created by their owner; if that is this application, register the topology of the file that declares them"
		}
	}
	return s
}

// Option configures Reconcile.
type Option func(*options)

type options struct{ unsafe map[string]bool }

// AllowUnsafe lets Auto apply changes that may lose data or messages to the
// named resources: "STREAM" or "STREAM/durable". Immutable fields still cannot
// change.
func AllowUnsafe(names ...string) Option {
	return func(o *options) {
		for _, n := range names {
			o.unsafe[n] = true
		}
	}
}

// Reconcile brings the server in line with the plan as far as mode permits.
// The returned Diff describes the state before any change. Nothing is changed
// when the plan contains a missing external stream or a forbidden change.
func Reconcile(ctx context.Context, js jetstream.JetStream, plan Plan, mode Mode, opts ...Option) (Diff, error) {
	o := options{unsafe: map[string]bool{}}
	for _, f := range opts {
		f(&o)
	}
	plan, err := Merge(plan)
	if err != nil {
		return Diff{}, fmt.Errorf("protonats/topology: %w", err)
	}
	if mode == Manual {
		return Diff{}, nil
	}
	diff, err := Compare(ctx, js, plan)
	if err != nil || diff.Empty() {
		return diff, err
	}
	if mode == Validate {
		return diff, &Error{Reason: "the server does not match the plan", Diff: diff}
	}
	var refused Diff
	for _, it := range diff.Items {
		var bad []Change
		for _, c := range it.Changes {
			if c.Immutable || c.Unsafe != "" && !o.unsafe[it.Name] {
				bad = append(bad, c)
			}
		}
		if it.Action == Missing || len(bad) > 0 {
			it.Changes = bad
			refused.Items = append(refused.Items, it)
		}
	}
	if !refused.Empty() {
		return diff, &Error{Reason: "the plan cannot be applied without a decision by the operator", Diff: refused}
	}
	// Replicas of the application may do the same concurrently. Creating an
	// identical resource succeeds; after losing a race with a different
	// declaration the state is compared again.
	for attempt := 0; ; attempt++ {
		err := apply(ctx, js, plan, o)
		if err == nil {
			return diff, nil
		}
		if attempt == 3 || !errors.Is(err, errRace) {
			return diff, fmt.Errorf("protonats/topology: %w", err)
		}
		select {
		case <-time.After(100 * time.Millisecond):
		case <-ctx.Done():
			return diff, ctx.Err()
		}
	}
}

var errRace = errors.New("the resource was changed concurrently")

// Compare returns the differences between the plan and the server without
// changing anything.
func Compare(ctx context.Context, js jetstream.JetStream, plan Plan) (Diff, error) {
	var d Diff
	for _, e := range plan.External {
		it, err := compareExternal(ctx, js, e)
		if err != nil {
			return d, err
		}
		if it != nil {
			d.Items = append(d.Items, *it)
		}
	}
	for _, s := range plan.Streams {
		it, _, err := compareStream(ctx, js, s)
		if err != nil {
			return d, err
		}
		if it != nil {
			d.Items = append(d.Items, *it)
		}
	}
	for _, b := range plan.Buckets {
		it, err := compareBucket(ctx, js, b)
		if err != nil {
			return d, err
		}
		if it != nil {
			d.Items = append(d.Items, *it)
		}
	}
	for _, c := range plan.Consumers {
		it, _, err := compareConsumer(ctx, js, c)
		if err != nil {
			return d, err
		}
		if it != nil {
			d.Items = append(d.Items, *it)
		}
	}
	return d, nil
}

func compareExternal(ctx context.Context, js jetstream.JetStream, e ExternalStream) (*Item, error) {
	it := &Item{Kind: "stream", Name: e.Name, External: true, Action: Missing}
	s, err := js.Stream(ctx, e.Name)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return it, nil
	}
	if err != nil {
		return nil, fmt.Errorf("protonats/topology: read stream %s: %w", e.Name, err)
	}
	have := s.CachedInfo().Config
	if have.Mirror != nil || len(have.Sources) > 0 {
		return nil, nil // subjects come from another stream
	}
	for _, sub := range e.Subjects {
		if !subject.CoveredBy(have.Subjects, sub) {
			it.Changes = append(it.Changes, Change{Field: "subjects", Have: list(have.Subjects), Want: "captures " + sub})
		}
	}
	if len(it.Changes) == 0 {
		return nil, nil
	}
	return it, nil
}

func compareStream(ctx context.Context, js jetstream.JetStream, s StreamSpec) (*Item, *jetstream.StreamConfig, error) {
	st, err := js.Stream(ctx, s.Name)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return &Item{Kind: "stream", Name: s.Name, Action: Create}, nil, nil
	}
	if err != nil {
		return nil, nil, fmt.Errorf("protonats/topology: read stream %s: %w", s.Name, err)
	}
	have := st.CachedInfo().Config
	if ch := diffStream(s, have); len(ch) > 0 {
		return &Item{Kind: "stream", Name: s.Name, Action: Update, Changes: ch}, &have, nil
	}
	return nil, &have, nil
}

type differ []Change

func (d *differ) add(field string, have, want any, unsafe string) {
	*d = append(*d, Change{Field: field, Have: fmt.Sprint(have), Want: fmt.Sprint(want), Unsafe: unsafe})
}

func list(s []string) string { return "[" + strings.Join(s, " ") + "]" }

func when(cond bool, reason string) string {
	if cond {
		return reason
	}
	return ""
}

// diffStream compares the declared fields only.
func diffStream(want StreamSpec, have jetstream.StreamConfig) []Change {
	var d differ
	w := want.Config()
	a, b := slices.Sorted(slices.Values(have.Subjects)), slices.Sorted(slices.Values(w.Subjects))
	if !slices.Equal(a, b) {
		lost := slices.ContainsFunc(a, func(s string) bool { return !subject.CoveredBy(b, s) })
		d.add("subjects", list(a), list(b), when(lost, "some subjects would no longer be stored"))
	}
	if want.Description != nil && have.Description != w.Description {
		d.add("description", have.Description, w.Description, "")
	}
	if want.Retention != nil && have.Retention != w.Retention {
		d.add("retention", have.Retention, w.Retention, "stored messages may be removed")
	}
	if want.Storage != nil && have.Storage != w.Storage {
		d.add("storage", have.Storage, w.Storage, "the server cannot change the storage type")
		d[len(d)-1].Immutable = true
	}
	if want.Replicas != nil && have.Replicas != w.Replicas {
		d.add("replicas", have.Replicas, w.Replicas, when(w.Replicas < have.Replicas, "less redundancy"))
	}
	if want.MaxAge != nil && have.MaxAge != w.MaxAge {
		shrink := w.MaxAge != 0 && (have.MaxAge == 0 || w.MaxAge < have.MaxAge)
		d.add("max_age", have.MaxAge, w.MaxAge, when(shrink, "older messages would be removed"))
	}
	limit := func(field string, declared *int64, have, want int64) {
		if have = unlimited(have); declared != nil && have != want {
			d.add(field, have, want, when(want != -1 && (have == -1 || want < have), "messages above the limit would be removed"))
		}
	}
	limit("max_bytes", want.MaxBytes, have.MaxBytes, w.MaxBytes)
	limit("max_msgs", want.MaxMsgs, have.MaxMsgs, w.MaxMsgs)
	if want.Discard != nil && have.Discard != w.Discard {
		d.add("discard", have.Discard, w.Discard, "a full stream would behave differently")
	}
	// An explicit 0 asks for the server default, which the server fills in.
	if want.DuplicateWindow != nil && w.Duplicates != 0 && have.Duplicates != w.Duplicates {
		d.add("duplicate_window", have.Duplicates, w.Duplicates, when(w.Duplicates < have.Duplicates, "duplicates would be detected for a shorter time"))
	}
	return d
}

// overlayStream returns have with the declared fields replaced, so that fields
// Protonats does not know keep their values.
func overlayStream(want StreamSpec, have jetstream.StreamConfig) jetstream.StreamConfig {
	w := want.Config()
	have.Subjects = w.Subjects
	if want.Description != nil {
		have.Description = w.Description
	}
	if want.Retention != nil {
		have.Retention = w.Retention
	}
	if want.Replicas != nil {
		have.Replicas = w.Replicas
	}
	if want.MaxAge != nil {
		have.MaxAge = w.MaxAge
		if w.MaxAge > 0 && have.Duplicates > w.MaxAge {
			have.Duplicates = w.MaxAge
		}
	}
	if want.MaxBytes != nil {
		have.MaxBytes = w.MaxBytes
	}
	if want.MaxMsgs != nil {
		have.MaxMsgs = w.MaxMsgs
	}
	if want.Discard != nil {
		have.Discard = w.Discard
	}
	if want.DuplicateWindow != nil && w.Duplicates != 0 {
		have.Duplicates = w.Duplicates
	}
	return have
}

func filters(c jetstream.ConsumerConfig) []string {
	if c.FilterSubject != "" {
		return []string{c.FilterSubject}
	}
	return slices.Sorted(slices.Values(c.FilterSubjects))
}

func compareConsumer(ctx context.Context, js jetstream.JetStream, c ConsumerSpec) (*Item, *jetstream.ConsumerConfig, error) {
	name := c.Stream + "/" + c.Durable
	cons, err := js.Consumer(ctx, c.Stream, c.Durable)
	if errors.Is(err, jetstream.ErrConsumerNotFound) || errors.Is(err, jetstream.ErrStreamNotFound) {
		return &Item{Kind: "consumer", Name: name, Action: Create}, nil, nil
	}
	if err != nil {
		return nil, nil, fmt.Errorf("protonats/topology: read consumer %s: %w", name, err)
	}
	have := cons.CachedInfo().Config
	if ch := diffConsumer(c, have); len(ch) > 0 {
		return &Item{Kind: "consumer", Name: name, Action: Update, Changes: ch}, &have, nil
	}
	return nil, &have, nil
}

func diffConsumer(want ConsumerSpec, have jetstream.ConsumerConfig) []Change {
	var d differ
	w := want.Config()
	fixed := func(field string, have, want any) {
		d.add(field, have, want, "the server cannot change it")
		d[len(d)-1].Immutable = true
	}
	if have.AckPolicy != jetstream.AckExplicitPolicy {
		fixed("ack_policy", have.AckPolicy, w.AckPolicy)
	}
	if want.DeliverPolicy != nil && have.DeliverPolicy != w.DeliverPolicy {
		fixed("deliver_policy", have.DeliverPolicy, w.DeliverPolicy)
	}
	if a, b := filters(have), filters(w); !slices.Equal(a, b) {
		d.add("filter_subjects", list(a), list(b), "messages may be skipped or delivered unexpectedly")
	}
	if (want.AckWait != nil || len(want.Backoff) > 0) && have.AckWait != w.AckWait {
		d.add("ack_wait", have.AckWait, w.AckWait, "")
	}
	if want.MaxDeliver != nil && have.MaxDeliver != w.MaxDeliver {
		shrink := w.MaxDeliver != -1 && (have.MaxDeliver == -1 || w.MaxDeliver < have.MaxDeliver)
		d.add("max_deliver", have.MaxDeliver, w.MaxDeliver, when(shrink, "pending messages may never be delivered again"))
	}
	if want.MaxAckPending != nil && have.MaxAckPending != w.MaxAckPending {
		d.add("max_ack_pending", have.MaxAckPending, w.MaxAckPending, "")
	}
	if want.Backoff != nil && !slices.Equal(have.BackOff, w.BackOff) {
		d.add("backoff", have.BackOff, w.BackOff, "")
	}
	return d
}

func overlayConsumer(want ConsumerSpec, have jetstream.ConsumerConfig) jetstream.ConsumerConfig {
	w := want.Config()
	have.FilterSubject, have.FilterSubjects = w.FilterSubject, w.FilterSubjects
	if want.AckWait != nil || len(want.Backoff) > 0 {
		have.AckWait = w.AckWait
		have.BackOff = nil
	}
	if want.Backoff != nil {
		have.BackOff = w.BackOff
	}
	if want.MaxDeliver != nil {
		have.MaxDeliver = w.MaxDeliver
	}
	if want.MaxAckPending != nil {
		have.MaxAckPending = w.MaxAckPending
	}
	return have
}

func (b BucketSpec) config() jetstream.KeyValueConfig {
	return jetstream.KeyValueConfig{
		Bucket: b.Name, TTL: b.TTL, Replicas: max(1, b.Replicas), History: 1,
		Storage:     jetstream.FileStorage,
		Description: "Protonats dead-letter decisions",
	}
}

// compareBucket checks only existence: an existing bucket may be tuned freely.
func compareBucket(ctx context.Context, js jetstream.JetStream, b BucketSpec) (*Item, error) {
	_, err := js.KeyValue(ctx, b.Name)
	if errors.Is(err, jetstream.ErrBucketNotFound) {
		return &Item{Kind: "bucket", Name: b.Name, Action: Create}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("protonats/topology: read bucket %s: %w", b.Name, err)
	}
	return nil, nil
}

func apply(ctx context.Context, js jetstream.JetStream, plan Plan, o options) error {
	check := func(it *Item) error {
		for _, c := range it.Changes {
			if c.Immutable || c.Unsafe != "" && !o.unsafe[it.Name] {
				return &Error{Reason: "the plan cannot be applied without a decision by the operator", Diff: Diff{Items: []Item{*it}}}
			}
		}
		return nil
	}
	for _, s := range plan.Streams {
		it, have, err := compareStream(ctx, js, s)
		switch {
		case err != nil:
			return err
		case it == nil:
			continue
		case it.Action == Create:
			_, err = js.CreateStream(ctx, s.Config())
			if errors.Is(err, jetstream.ErrStreamNameAlreadyInUse) {
				err = errRace
			}
		default:
			if err = check(it); err == nil {
				_, err = js.UpdateStream(ctx, overlayStream(s, *have))
			}
		}
		if err != nil {
			return fmt.Errorf("%s stream %s: %w", it.Action, s.Name, err)
		}
	}
	for _, b := range plan.Buckets {
		it, err := compareBucket(ctx, js, b)
		if err != nil {
			return err
		}
		if it == nil {
			continue
		}
		if _, err = js.CreateKeyValue(ctx, b.config()); err != nil {
			if errors.Is(err, jetstream.ErrBucketExists) {
				err = errRace
			}
			return fmt.Errorf("create bucket %s: %w", b.Name, err)
		}
	}
	for _, c := range plan.Consumers {
		it, have, err := compareConsumer(ctx, js, c)
		switch {
		case err != nil:
			return err
		case it == nil:
			continue
		case it.Action == Create:
			_, err = js.CreateConsumer(ctx, c.Stream, c.Config())
			if errors.Is(err, jetstream.ErrConsumerExists) {
				err = errRace
			}
		default:
			if err = check(it); err == nil {
				_, err = js.UpdateConsumer(ctx, c.Stream, overlayConsumer(c, *have))
			}
		}
		if err != nil {
			return fmt.Errorf("%s consumer %s/%s: %w", it.Action, c.Stream, c.Durable, err)
		}
	}
	return nil
}
