package generator

import (
	"fmt"
	"path"
	"strings"
	"time"
	"unicode"

	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/compiler/protogen"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/reisei231/protonats/config"
	"github.com/reisei231/protonats/internal/subject"
	pnjs "github.com/reisei231/protonats/jetstream"
	protonatsv1 "github.com/reisei231/protonats/proto/protonats/v1"
	"github.com/reisei231/protonats/pubsub"
	"github.com/reisei231/protonats/rpc"
	"github.com/reisei231/protonats/topology"
)

type streamModel struct {
	spec     topology.StreamSpec
	external bool
	file     *protogen.File
	goName   string
}

type eventModel struct {
	msg       *protogen.Message
	transport protonatsv1.Transport
	stream    string
	subject   string // may be a template
	pattern   string // what consumers subscribe to
}

type rpcModel struct {
	method *protogen.Method
	desc   rpc.MethodDescriptor
}

// consumerModel has either core or js set.
type consumerModel struct {
	method *protogen.Method
	core   *pubsub.SubscriptionDescriptor
	js     *pnjs.ConsumerDescriptor
	// ownSubject is the literal subject of a method whose input message is not
	// an event. Such a binding gets its own publisher.
	ownSubject string
}

type serviceModel struct {
	svc       *protogen.Service
	settings  config.Service
	rpcs      []rpcModel
	consumers []consumerModel
}

type fileModel struct {
	file     *protogen.File
	streams  []streamModel // managed only
	events   []eventModel
	services []serviceModel
}

type builder struct {
	plugin  *protogen.Plugin
	errs    []error
	streams map[string]streamModel
}

// errorf reports an error at the declaration of d.
func (b *builder) errorf(d protoreflect.Descriptor, format string, args ...any) {
	f := d.ParentFile()
	where := f.Path()
	if d != protoreflect.Descriptor(f) {
		if loc := f.SourceLocations().ByDescriptor(d); len(loc.Path) > 0 {
			where = fmt.Sprintf("%s:%d:%d", where, loc.StartLine+1, loc.StartColumn+1)
		}
		where += ": " + string(d.FullName())
	}
	b.errs = append(b.errs, fmt.Errorf("%s: %s", where, fmt.Sprintf(format, args...)))
}

func (b *builder) check(d protoreflect.Descriptor, err error) {
	if err == nil {
		return
	}
	if list, ok := err.(interface{ Unwrap() []error }); ok { // errors.Join
		for _, e := range list.Unwrap() {
			b.check(d, e)
		}
		return
	}
	b.errorf(d, "%v", err)
}

func option[T proto.Message](d protoreflect.Descriptor, ext protoreflect.ExtensionType) (T, bool) {
	var zero T
	if !proto.HasExtension(d.Options(), ext) {
		return zero, false
	}
	v, ok := proto.GetExtension(d.Options(), ext).(T)
	return v, ok
}

func toInt(p *int32) *int {
	if p == nil {
		return nil
	}
	return new(int(*p))
}

func (b *builder) duration(d protoreflect.Descriptor, field string, v *durationpb.Duration) *time.Duration {
	if v == nil {
		return nil
	}
	if err := v.CheckValid(); err != nil {
		b.errorf(d, "%s: %v", field, err)
		return nil
	}
	return new(v.AsDuration())
}

func (b *builder) build() []*fileModel {
	for _, f := range b.plugin.Files {
		b.collectStreams(f)
	}
	var out []*fileModel
	for _, f := range b.plugin.Files {
		if f.Generate {
			out = append(out, b.file(f))
		}
	}
	b.crossCheck(out)
	return out
}

func (b *builder) collectStreams(f *protogen.File) {
	if !proto.HasExtension(f.Desc.Options(), protonatsv1.E_Stream) {
		return
	}
	for _, o := range proto.GetExtension(f.Desc.Options(), protonatsv1.E_Stream).([]*protonatsv1.StreamOptions) {
		s := streamModel{file: f, external: o.External, goName: streamGoName(o.Name)}
		s.spec = topology.StreamSpec{
			Name: o.Name, Subjects: o.Subjects, Description: o.Description,
			Replicas: toInt(o.Replicas), MaxBytes: o.MaxBytes, MaxMsgs: o.MaxMsgs,
			MaxAge:          b.duration(f.Desc, "stream "+o.Name+": max_age", o.MaxAge),
			DuplicateWindow: b.duration(f.Desc, "stream "+o.Name+": duplicate_window", o.DuplicateWindow),
		}
		switch o.Retention {
		case protonatsv1.Retention_RETENTION_LIMITS:
			s.spec.Retention = new(jetstream.LimitsPolicy)
		case protonatsv1.Retention_RETENTION_INTEREST:
			s.spec.Retention = new(jetstream.InterestPolicy)
		case protonatsv1.Retention_RETENTION_WORK_QUEUE:
			s.spec.Retention = new(jetstream.WorkQueuePolicy)
		}
		switch o.Storage {
		case protonatsv1.Storage_STORAGE_FILE:
			s.spec.Storage = new(jetstream.FileStorage)
		case protonatsv1.Storage_STORAGE_MEMORY:
			s.spec.Storage = new(jetstream.MemoryStorage)
		}
		switch o.Discard {
		case protonatsv1.Discard_DISCARD_OLD:
			s.spec.Discard = new(jetstream.DiscardOld)
		case protonatsv1.Discard_DISCARD_NEW:
			s.spec.Discard = new(jetstream.DiscardNew)
		}
		if err := s.spec.Validate(); err != nil {
			b.check(f.Desc, err)
			continue
		}
		old, dup := b.streams[o.Name]
		switch {
		case !dup || old.external && !s.external:
			b.streams[o.Name] = s
		case s.external:
		default:
			if _, err := topology.Merge(topology.Plan{Streams: []topology.StreamSpec{old.spec}}, topology.Plan{Streams: []topology.StreamSpec{s.spec}}); err != nil {
				b.errorf(f.Desc, "%v (the other declaration is in %s)", err, old.file.Desc.Path())
			} else {
				b.errorf(f.Desc, "stream %s is already declared in %s; mark one declaration external: true", o.Name, old.file.Desc.Path())
			}
		}
	}
}

func streamGoName(s string) string {
	var out strings.Builder
	for _, w := range strings.FieldsFunc(s, func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) }) {
		if strings.ToUpper(w) == w {
			w = strings.ToLower(w)
		}
		r := []rune(w)
		out.WriteString(string(unicode.ToUpper(r[0])) + string(r[1:]))
	}
	return out.String() + "Stream"
}

func fileGoName(f *protogen.File) string {
	base := strings.TrimSuffix(path.Base(f.Desc.Path()), ".proto")
	var out strings.Builder
	for _, w := range strings.FieldsFunc(base, func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) }) {
		r := []rune(w)
		out.WriteString(string(unicode.ToUpper(r[0])) + string(r[1:]))
	}
	return out.String()
}

func (b *builder) file(f *protogen.File) *fileModel {
	m := &fileModel{file: f}
	if proto.HasExtension(f.Desc.Options(), protonatsv1.E_Stream) {
		for _, o := range proto.GetExtension(f.Desc.Options(), protonatsv1.E_Stream).([]*protonatsv1.StreamOptions) {
			if s, ok := b.streams[o.Name]; ok && s.file == f && !s.external {
				m.streams = append(m.streams, s)
			}
		}
	}
	var walk func([]*protogen.Message)
	walk = func(list []*protogen.Message) {
		for _, msg := range list {
			if e := b.event(msg, true); e != nil {
				m.events = append(m.events, *e)
			}
			walk(msg.Messages)
		}
	}
	walk(f.Messages)
	for _, s := range f.Services {
		if sm := b.service(s); sm != nil {
			m.services = append(m.services, *sm)
		}
	}
	return m
}

// event returns the binding of msg, or nil. Problems are reported only when
// the message itself is being generated.
func (b *builder) event(msg *protogen.Message, report bool) *eventModel {
	o, ok := option[*protonatsv1.EventOptions](msg.Desc, protonatsv1.E_Event)
	if !ok {
		return nil
	}
	e := &eventModel{msg: msg, transport: o.Transport, stream: o.Stream, subject: o.Subject, pattern: o.Subject}
	var err error
	if subject.IsTemplate(o.Subject) {
		var t *subject.Template
		if t, err = subject.ParseTemplate(o.Subject); err == nil {
			e.pattern = t.Pattern()
			err = t.Check(msg.Desc)
		}
	} else {
		err = subject.ValidateLiteral(e.subject)
	}
	if e.transport == protonatsv1.Transport_TRANSPORT_UNSPECIFIED {
		e.transport = protonatsv1.Transport_CORE
		if o.Stream != "" {
			e.transport = protonatsv1.Transport_JETSTREAM
		}
	}
	if !report {
		return e
	}
	if err != nil {
		b.check(msg.Desc, err)
		return e
	}
	switch e.transport {
	case protonatsv1.Transport_CORE:
		if o.Stream != "" {
			b.errorf(msg.Desc, "stream does not apply to transport CORE")
		}
	case protonatsv1.Transport_JETSTREAM:
		if o.Stream == "" {
			b.errorf(msg.Desc, "transport JETSTREAM requires stream")
			break
		}
		b.captured(msg.Desc, "stream", o.Stream, e.pattern)
	}
	return e
}

// captured checks that a declared stream stores the subject.
func (b *builder) captured(d protoreflect.Descriptor, field, stream, sub string) {
	s, ok := b.streams[stream]
	if !ok {
		b.errorf(d, "%s %q is not declared in this file or its imports; declare it, with external: true if somebody else operates it", field, stream)
		return
	}
	if sub != "" && !subject.CoveredBy(s.spec.Subjects, sub) {
		b.errorf(d, "stream %s does not capture subject %q, it has %q", stream, sub, s.spec.Subjects)
	}
}

func (b *builder) service(s *protogen.Service) *serviceModel {
	o, _ := option[*protonatsv1.ServiceOptions](s.Desc, protonatsv1.E_Service)
	if o == nil {
		o = &protonatsv1.ServiceOptions{}
	}
	if o.Exclude {
		return nil
	}
	m := &serviceModel{svc: s, settings: config.Service{Concurrency: toInt(o.Concurrency)}}
	if o.Concurrency != nil && *o.Concurrency < 1 {
		b.errorf(s.Desc, "concurrency must be at least 1")
	}
	timeout := b.duration(s.Desc, "timeout", o.Timeout)
	for _, method := range s.Methods {
		d := method.Desc
		ro, isRPC := option[*protonatsv1.RpcOptions](d, protonatsv1.E_Rpc)
		co, isConsumer := option[*protonatsv1.ConsumerOptions](d, protonatsv1.E_Consumer)
		if isRPC && isConsumer {
			b.errorf(d, "the rpc and consumer options are mutually exclusive")
			continue
		}
		if isRPC && ro.Exclude {
			continue
		}
		if d.IsStreamingClient() {
			kind := "client streaming"
			if d.IsStreamingServer() {
				kind = "bidirectional streaming"
			}
			b.errorf(d, "%s is not supported (planned after v1.1); leave the method out with option (protonats.v1.rpc) = {exclude: true}", kind)
			continue
		}
		if isConsumer {
			if d.IsStreamingServer() {
				b.errorf(d, "a consumer must not return a stream")
				continue
			}
			if c := b.consumer(method, co, o.QueueGroup); c != nil {
				m.consumers = append(m.consumers, *c)
			}
			continue
		}
		if ro == nil {
			ro = &protonatsv1.RpcOptions{}
		}
		desc := rpc.MethodDescriptor{
			Service: string(s.Desc.FullName()), Name: string(d.Name()),
			Subject:    "rpc." + string(s.Desc.FullName()) + "." + string(d.Name()),
			Idempotent: ro.Idempotent, ServerStreaming: d.IsStreamingServer(),
			Settings: config.Method{QueueGroup: o.QueueGroup},
		}
		if !desc.ServerStreaming {
			desc.Settings.Timeout = timeout
		}
		desc.Settings.StreamWindow = toInt(ro.StreamWindow)
		desc.Settings.IdleTimeout = b.duration(d, "idle_timeout", ro.IdleTimeout)
		if ro.Subject != nil {
			desc.Subject = *ro.Subject
		}
		if ro.Timeout != nil {
			desc.Settings.Timeout = b.duration(d, "timeout", ro.Timeout)
		}
		if r := ro.Retry; r != nil {
			desc.Settings.MaxAttempts = toInt(r.MaxAttempts)
			desc.Settings.InitialBackoff = b.duration(d, "retry.initial_backoff", r.InitialBackoff)
			desc.Settings.MaxBackoff = b.duration(d, "retry.max_backoff", r.MaxBackoff)
			desc.Settings.AttemptTimeout = b.duration(d, "retry.attempt_timeout", r.AttemptTimeout)
		}
		_, err := desc.Effective(desc.Settings)
		b.check(d, err)
		m.rpcs = append(m.rpcs, rpcModel{method: method, desc: desc})
	}
	return m
}

// setFields calls f for every field of m that is present.
func setFields(m proto.Message, f func(protoreflect.FieldDescriptor)) {
	r := m.ProtoReflect()
	fields := r.Descriptor().Fields()
	for i := range fields.Len() {
		if r.Has(fields.Get(i)) {
			f(fields.Get(i))
		}
	}
}

func (b *builder) consumer(method *protogen.Method, o *protonatsv1.ConsumerOptions, queueDefault *string) *consumerModel {
	d := method.Desc
	before := len(b.errs)
	if out := method.Output.Desc.FullName(); out != "google.protobuf.Empty" {
		b.errorf(d, "a consumer must return google.protobuf.Empty, not %s", out)
	}
	if o.Subject != nil && len(o.FilterSubjects) > 0 {
		b.errorf(d, "subject and filter_subjects are mutually exclusive")
	}
	transport, stream := o.Transport, o.Stream
	subjects := o.FilterSubjects
	if o.Subject != nil {
		subjects = []string{*o.Subject}
	}
	own := len(subjects) > 0
	event := b.event(method.Input, false)
	switch {
	case event != nil:
		if transport == protonatsv1.Transport_TRANSPORT_UNSPECIFIED {
			transport = event.transport
		}
		if !own {
			if transport != event.transport {
				b.errorf(d, "transport %s differs from %s of event %s; such a binding needs its own subject", transport, event.transport, method.Input.Desc.FullName())
			}
			subjects = []string{event.pattern}
		}
		if stream == "" && transport == event.transport {
			stream = event.stream
		}
	case !own:
		b.errorf(d, "subject is required, because %s has no (protonats.v1.event) option", method.Input.Desc.FullName())
	}
	if transport == protonatsv1.Transport_TRANSPORT_UNSPECIFIED {
		transport = protonatsv1.Transport_CORE
		if stream != "" {
			transport = protonatsv1.Transport_JETSTREAM
		}
	}
	base := consumerModel{method: method}
	if event == nil && len(subjects) == 1 && !subject.HasWildcard(subjects[0]) {
		base.ownSubject = subjects[0]
	}

	set := config.Consumer{
		QueueGroup: o.QueueGroup, Concurrency: toInt(o.Concurrency),
		AckWait: b.duration(d, "ack_wait", o.AckWait), MaxDeliver: toInt(o.MaxDeliver), MaxAckPending: toInt(o.MaxAckPending),
		BatchSize: toInt(o.BatchSize), PullTimeout: b.duration(d, "pull_timeout", o.PullTimeout),
		MaxProcessingAttempts: toInt(o.MaxProcessingAttempts),
		InProgressInterval:    b.duration(d, "in_progress_interval", o.InProgressInterval),
	}
	if r := o.Redelivery; r != nil {
		set.RedeliveryInitialDelay = b.duration(d, "redelivery.initial_delay", r.InitialDelay)
		set.RedeliveryMaxDelay = b.duration(d, "redelivery.max_delay", r.MaxDelay)
	}
	for _, v := range o.Backoff {
		if x := b.duration(d, "backoff", v); x != nil {
			set.Backoff = append(set.Backoff, *x)
		}
	}
	service, name := string(method.Parent.Desc.FullName()), string(d.Name())
	message := string(method.Input.Desc.FullName())

	if transport == protonatsv1.Transport_CORE {
		setFields(o, func(f protoreflect.FieldDescriptor) {
			if n := f.Number(); n == 2 || n == 4 || n >= 10 {
				b.errorf(d, "%s applies to JetStream only, but the transport is CORE", f.Name())
			}
		})
		if len(b.errs) > before {
			return nil
		}
		if set.QueueGroup == nil {
			set.QueueGroup = queueDefault
		}
		base.core = &pubsub.SubscriptionDescriptor{Service: service, Method: name, MessageType: message, Subject: subjects[0], Settings: set}
		_, err := base.core.Effective(set)
		b.check(d, err)
		return &base
	}

	js := &pnjs.ConsumerDescriptor{
		Service: service, Method: name, MessageType: message,
		Stream: stream, Durable: o.Durable, FilterSubjects: subjects,
		Manual: o.AckMode == protonatsv1.AckMode_ACK_MODE_MANUAL, Settings: set,
	}
	switch o.DeliverPolicy {
	case protonatsv1.DeliverPolicy_DELIVER_ALL:
		js.DeliverPolicy = new(jetstream.DeliverAllPolicy)
	case protonatsv1.DeliverPolicy_DELIVER_NEW:
		js.DeliverPolicy = new(jetstream.DeliverNewPolicy)
	case protonatsv1.DeliverPolicy_DELIVER_LAST:
		js.DeliverPolicy = new(jetstream.DeliverLastPolicy)
	case protonatsv1.DeliverPolicy_DELIVER_LAST_PER_SUBJECT:
		js.DeliverPolicy = new(jetstream.DeliverLastPerSubjectPolicy)
	}
	if dl := o.DeadLetter; dl != nil {
		js.DeadLetter = &pnjs.DeadLetterTarget{Stream: dl.Stream, Subject: dl.Subject}
	}
	if stream == "" {
		b.errorf(d, "a JetStream consumer requires stream")
	}
	if o.Durable == "" {
		b.errorf(d, "a JetStream consumer requires durable")
	}
	if len(b.errs) > before {
		return nil
	}
	for _, s := range subjects {
		b.captured(d, "stream", stream, s)
	}
	if dl := js.DeadLetter; dl != nil {
		b.captured(d, "dead_letter.stream", dl.Stream, dl.Subject)
	}
	_, _, err := js.Effective(set)
	b.check(d, err)
	base.js = js
	return &base
}

// crossCheck finds conflicts between the files of one invocation.
func (b *builder) crossCheck(files []*fileModel) {
	type use struct {
		d       protoreflect.Descriptor
		subject string
		queue   string
	}
	var rpcs, core []use
	durables := map[string]protoreflect.Descriptor{}
	for _, f := range files {
		for _, s := range f.services {
			for _, m := range s.rpcs {
				for _, o := range rpcs {
					if o.subject == m.desc.Subject {
						b.errorf(m.method.Desc, "subject %s is already used by %s", o.subject, o.d.FullName())
					}
				}
				for _, st := range b.streams {
					if subject.CoveredBy(st.spec.Subjects, m.desc.Subject) {
						b.errorf(m.method.Desc, "subject %s is captured by stream %s, whose confirmation would be taken for the response", m.desc.Subject, st.spec.Name)
					}
				}
				rpcs = append(rpcs, use{d: m.method.Desc, subject: m.desc.Subject})
			}
			for _, c := range s.consumers {
				if c.js != nil {
					key := c.js.Stream + "/" + c.js.Durable
					if o, dup := durables[key]; dup {
						b.errorf(c.method.Desc, "durable %q of stream %s is already used by %s", c.js.Durable, c.js.Stream, o.FullName())
					}
					durables[key] = c.method.Desc
					continue
				}
				cfg, err := c.core.Effective(c.core.Settings)
				if err != nil {
					continue
				}
				u := use{c.method.Desc, c.core.Subject, cfg.QueueGroup}
				for _, o := range core {
					if u.queue != "" && u.queue == o.queue && subject.Overlap(u.subject, o.subject) {
						b.errorf(u.d, "shares queue group %q and subject with %s, so each event would reach only one of them; set different queue groups", u.queue, o.d.FullName())
					}
				}
				core = append(core, u)
			}
		}
	}
	for _, r := range rpcs {
		for _, c := range core {
			if subject.Overlap(r.subject, c.subject) {
				b.errorf(c.d, "subject %s also matches the RPC %s", c.subject, r.d.FullName())
			}
		}
	}
	b.goNames(files)
}

// goNames finds collisions between generated identifiers and everything else
// in the same Go package.
func (b *builder) goNames(files []*fileModel) {
	type key struct {
		pkg  protogen.GoImportPath
		name string
	}
	owner := map[key]string{}
	for _, f := range b.plugin.Files {
		add := func(id protogen.GoIdent) { owner[key{id.GoImportPath, id.GoName}] = "code generated by protoc-gen-go" }
		enums := func(list []*protogen.Enum) {
			for _, e := range list {
				add(e.GoIdent)
				for _, v := range e.Values {
					add(v.GoIdent)
				}
			}
		}
		var walk func([]*protogen.Message)
		walk = func(list []*protogen.Message) {
			for _, m := range list {
				add(m.GoIdent)
				enums(m.Enums)
				for _, fd := range m.Fields {
					if fd.Oneof != nil && !fd.Oneof.Desc.IsSynthetic() {
						add(fd.GoIdent)
					}
				}
				walk(m.Messages)
			}
		}
		enums(f.Enums)
		walk(f.Messages)
	}
	for _, f := range files {
		claim := func(d protoreflect.Descriptor, names ...string) {
			for _, n := range names {
				k := key{f.file.GoImportPath, n}
				if o, dup := owner[k]; dup {
					b.errorf(d, "generated Go name %s collides with %s", n, o)
					continue
				}
				owner[k] = "code generated for " + string(d.FullName())
			}
		}
		for _, s := range f.streams {
			claim(f.file.Desc, s.goName, s.goName+"Config")
		}
		if f.hasTopology() {
			claim(f.file.Desc, fileGoName(f.file)+"Topology")
		}
		if len(f.streams) > 0 {
			claim(f.file.Desc, "Register"+fileGoName(f.file)+"Topology")
		}
		for _, e := range f.events {
			n := e.msg.GoIdent.GoName
			if e.pattern != e.subject {
				claim(e.msg.Desc, n+"SubjectPattern")
			}
			claim(e.msg.Desc, n+"Subject", n+"Publisher", "New"+n+"Publisher", "Register"+n+"Handler")
			if e.transport == protonatsv1.Transport_JETSTREAM {
				claim(e.msg.Desc, "Register"+n+"ManualHandler")
			}
		}
		for _, s := range f.services {
			n := s.svc.GoName
			if len(s.rpcs) > 0 {
				claim(s.svc.Desc, n+"NATSClient", "New"+n+"NATSClient", unexport(n)+"NATSClient",
					n+"NATSServer", "Unimplemented"+n+"NATSServer", "Register"+n+"NATSServer", n+"NATSDescriptor")
			}
			if len(s.consumers) > 0 {
				claim(s.svc.Desc, n+"Consumers", "Register"+n+"Consumers", n+"ConsumerRegistrar")
			}
			for _, m := range s.rpcs {
				claim(m.method.Desc, n+"_"+m.method.GoName+"_NATSSubject")
			}
			for _, c := range s.consumers {
				p := n + "_" + c.method.GoName
				if c.core != nil {
					claim(c.method.Desc, p+"_Subscription")
				} else {
					claim(c.method.Desc, p+"_Consumer", p+"_ConsumerConfig")
				}
				if c.ownSubject != "" {
					claim(c.method.Desc, p+"_Publisher", "New"+p+"_Publisher")
				}
			}
		}
	}
}

func (f *fileModel) hasTopology() bool {
	if len(f.streams) > 0 {
		return true
	}
	for _, s := range f.services {
		for _, c := range s.consumers {
			if c.js != nil {
				return true
			}
		}
	}
	return false
}

func unexport(s string) string {
	r := []rune(s)
	r[0] = unicode.ToLower(r[0])
	return string(r)
}
