// Package protocol implements the Protonats wire format, version 1. The format
// is specified in docs/wire-protocol.md.
package protocol

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/reisei231/protonats/metadata"
	protonatsv1 "github.com/reisei231/protonats/proto/protonats/v1"
	"github.com/reisei231/protonats/status"
)

// Version is the protocol version written by this library.
const Version = "1"

// Header names. NATS header names are case-sensitive.
const (
	HeaderVersion       = "Protonats-Version"
	HeaderRequestID     = "Protonats-Request-Id"
	HeaderCorrelationID = "Protonats-Correlation-Id"
	HeaderTimeout       = "Protonats-Timeout"
	HeaderAttempt       = "Protonats-Attempt"
	HeaderStatus        = "Protonats-Status"
	HeaderMessage       = "Protonats-Message"
	HeaderMessageType   = "Protonats-Message-Type"
	HeaderMetaPrefix    = "Protonats-Meta-"
	HeaderStream        = "Protonats-Stream"
	HeaderStreamID      = "Protonats-Stream-Id"
	HeaderStreamSeq     = "Protonats-Stream-Seq"
	HeaderStreamWindow  = "Protonats-Stream-Window"
	HeaderStreamIdle    = "Protonats-Stream-Idle-Timeout"
	HeaderStreamControl = "Protonats-Stream-Control"
	HeaderTraceParent   = "traceparent"
	HeaderTraceState    = "tracestate"

	HeaderDLQStream     = "Protonats-Dlq-Stream"
	HeaderDLQSubject    = "Protonats-Dlq-Subject"
	HeaderDLQDurable    = "Protonats-Dlq-Durable"
	HeaderDLQSequence   = "Protonats-Dlq-Sequence"
	HeaderDLQReason     = "Protonats-Dlq-Reason"
	HeaderDLQError      = "Protonats-Dlq-Error"
	HeaderDLQDeliveries = "Protonats-Dlq-Deliveries"
	HeaderDLQTime       = "Protonats-Dlq-Time"
	HeaderDLQPublished  = "Protonats-Dlq-Published-At"
)

// Limits applied to both sent and received messages.
const (
	MaxHeaderBytes  = 16 << 10
	MaxIDBytes      = 128
	MaxMessageBytes = 2 << 10
)

// ErrVersion reports a message written by an unknown protocol version.
var ErrVersion = errors.New("unsupported protonats protocol version")

// Escape percent-encodes everything except visible ASCII without '%'.
func Escape(s string) string {
	const hexDigits = "0123456789ABCDEF"
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if c := s[i]; c > 0x20 && c < 0x7f && c != '%' {
			b.WriteByte(c)
		} else {
			b.WriteByte('%')
			b.WriteByte(hexDigits[c>>4])
			b.WriteByte(hexDigits[c&15])
		}
	}
	return b.String()
}

// Unescape reverses Escape.
func Unescape(s string) (string, error) {
	if !strings.Contains(s, "%") {
		return s, nil
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] != '%' {
			b.WriteByte(s[i])
			continue
		}
		if i+2 >= len(s) {
			return "", fmt.Errorf("truncated escape in %q", s)
		}
		n, err := strconv.ParseUint(s[i+1:i+3], 16, 8)
		if err != nil {
			return "", fmt.Errorf("invalid escape in %q", s)
		}
		b.WriteByte(byte(n))
		i += 2
	}
	return b.String(), nil
}

func validKey(k string) bool {
	if k == "" {
		return false
	}
	for i := 0; i < len(k); i++ {
		c := k[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' && c != '_' && c != '.' {
			return false
		}
	}
	return true
}

func validID(id string) bool {
	if len(id) > MaxIDBytes {
		return false
	}
	for i := 0; i < len(id); i++ {
		if id[i] <= 0x20 || id[i] >= 0x7f {
			return false
		}
	}
	return true
}

func validTraceParent(s string) bool {
	if len(s) < 55 || len(s) > 256 || s[2] != '-' || s[35] != '-' || s[52] != '-' {
		return false
	}
	return validID(s[:55])
}

func validTraceState(s string) bool {
	if len(s) > 512 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] >= 0x7f {
			return false
		}
	}
	return true
}

// HeaderSize approximates the encoded size of h.
func HeaderSize(h nats.Header) int {
	n := 0
	for k, vs := range h {
		for _, v := range vs {
			n += len(k) + len(v) + 4
		}
	}
	return n
}

// CheckHeader enforces the header size limit.
func CheckHeader(h nats.Header) error {
	if n := HeaderSize(h); n > MaxHeaderBytes {
		return fmt.Errorf("headers take %d bytes, the limit is %d", n, MaxHeaderBytes)
	}
	return nil
}

// WriteContext writes the version, the identity and the outgoing metadata of
// ctx. The request ID is passed separately because it is new for every call.
func WriteContext(ctx context.Context, h nats.Header, requestID string) error {
	call := metadata.CallFrom(ctx)
	correlation := call.CorrelationID
	if correlation == "" {
		correlation = requestID
	}
	if !validID(requestID) || !validID(correlation) {
		return fmt.Errorf("request and correlation IDs must be at most %d visible ASCII characters", MaxIDBytes)
	}
	h.Set(HeaderVersion, Version)
	h.Set(HeaderRequestID, requestID)
	h.Set(HeaderCorrelationID, correlation)
	if validTraceParent(call.TraceParent) {
		h.Set(HeaderTraceParent, call.TraceParent)
		if call.TraceState != "" && validTraceState(call.TraceState) {
			h.Set(HeaderTraceState, call.TraceState)
		}
	}
	for k, vs := range metadata.Outgoing(ctx) {
		if !validKey(k) {
			return fmt.Errorf("invalid metadata key %q", k)
		}
		for _, v := range vs {
			h.Add(HeaderMetaPrefix+k, Escape(v))
		}
	}
	return CheckHeader(h)
}

// ReadContext adds the identity and the metadata in h to ctx. Messages without
// a version header are accepted, so that plain NATS clients can take part.
func ReadContext(ctx context.Context, h nats.Header) (context.Context, error) {
	if v := h.Get(HeaderVersion); v != "" && v != Version {
		return ctx, fmt.Errorf("%w %q", ErrVersion, Escape(truncate(v, 32)))
	}
	if err := CheckHeader(h); err != nil {
		return ctx, err
	}
	call := metadata.Call{
		RequestID:     h.Get(HeaderRequestID),
		CorrelationID: h.Get(HeaderCorrelationID),
	}
	if !validID(call.RequestID) || !validID(call.CorrelationID) {
		return ctx, errors.New("invalid request or correlation ID")
	}
	if call.RequestID == "" {
		call.RequestID = metadata.NewID()
	}
	if call.CorrelationID == "" {
		call.CorrelationID = call.RequestID
	}
	// An invalid trace context is ignored, as W3C Trace Context requires.
	if p := h.Get(HeaderTraceParent); validTraceParent(p) {
		call.TraceParent = p
		if s := h.Get(HeaderTraceState); validTraceState(s) {
			call.TraceState = s
		}
	}
	if a := h.Get(HeaderAttempt); a != "" {
		n, err := strconv.ParseUint(a, 10, 16)
		if err != nil || n == 0 {
			return ctx, errors.New("invalid " + HeaderAttempt)
		}
		call.Attempt = int(n)
	}
	md := metadata.MD{}
	for k, vs := range h {
		key, ok := strings.CutPrefix(k, HeaderMetaPrefix)
		if !ok {
			continue
		}
		if !validKey(key) {
			return ctx, errors.New("invalid metadata key")
		}
		for _, v := range vs {
			s, err := Unescape(v)
			if err != nil {
				return ctx, fmt.Errorf("metadata %s: %w", key, err)
			}
			md[key] = append(md[key], s)
		}
	}
	return metadata.NewIncoming(metadata.WithCall(ctx, call), md), nil
}

// FormatTimeout encodes a remaining budget as whole milliseconds, at least 1.
func FormatTimeout(d time.Duration) string {
	return strconv.FormatInt(max(1, d.Milliseconds()), 10)
}

// ReadTimeout returns the budget in h, or 0 when there is none.
func ReadTimeout(h nats.Header) (time.Duration, error) {
	s := h.Get(HeaderTimeout)
	if s == "" {
		return 0, nil
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n <= 0 {
		return 0, errors.New("invalid " + HeaderTimeout)
	}
	if n > math.MaxInt64/int64(time.Millisecond) {
		return math.MaxInt64, nil
	}
	return time.Duration(n) * time.Millisecond, nil
}

// SuccessResponse builds the response of a successful call.
func SuccessResponse(requestID string, body []byte) *nats.Msg {
	return &nats.Msg{Data: body, Header: nats.Header{
		HeaderVersion:   {Version},
		HeaderRequestID: {requestID},
		HeaderStatus:    {"0"},
	}}
}

// ErrorResponse builds the response of a failed call.
func ErrorResponse(requestID string, e *status.Error) *nats.Msg {
	m := &nats.Msg{Header: nats.Header{
		HeaderVersion:   {Version},
		HeaderRequestID: {requestID},
		HeaderStatus:    {strconv.FormatUint(uint64(e.Code()), 10)},
	}}
	if e.Message() != "" {
		m.Header.Set(HeaderMessage, Escape(truncate(e.Message(), MaxMessageBytes)))
	}
	if len(e.Details()) > 0 {
		// Details that cannot be encoded are dropped: the code matters more.
		m.Data, _ = proto.Marshal(&protonatsv1.ErrorDetails{Details: e.Details()})
	}
	return m
}

// ReadResponse returns the body of a successful response or the error it
// describes. A response that breaks the protocol is reported as DataLoss.
func ReadResponse(m *nats.Msg) ([]byte, error) {
	if v := m.Header.Get(HeaderVersion); v != Version {
		if v == "" {
			return nil, status.New(status.DataLoss, "response is not a protonats message")
		}
		return nil, status.Wrap(status.DataLoss, ErrVersion, "response uses another protocol version")
	}
	n, err := strconv.ParseUint(m.Header.Get(HeaderStatus), 10, 32)
	if err != nil {
		return nil, status.New(status.DataLoss, "response has no valid status")
	}
	if n == 0 {
		return m.Data, nil
	}
	text, err := Unescape(m.Header.Get(HeaderMessage))
	if err != nil {
		text = ""
	}
	e := status.New(status.Code(n), text)
	if len(m.Data) > 0 {
		var d protonatsv1.ErrorDetails
		if proto.Unmarshal(m.Data, &d) == nil {
			for _, a := range d.Details {
				e, _ = e.WithDetails(a) // an Any never fails to encode
			}
		}
	}
	return nil, e
}

// EventHeader writes the headers of an event.
func EventHeader(ctx context.Context, h nats.Header, requestID string, m proto.Message) error {
	h.Set(HeaderMessageType, string(m.ProtoReflect().Descriptor().FullName()))
	return WriteContext(ctx, h, requestID)
}

// CheckMessageType rejects an event of another type. A missing header is fine.
func CheckMessageType(h nats.Header, want string) error {
	if got := h.Get(HeaderMessageType); got != "" && got != want {
		return fmt.Errorf("message type is %s, want %s", Escape(truncate(got, 256)), want)
	}
	return nil
}

// UserHeader copies user-supplied headers and refuses names owned by the
// protocol or by the NATS server.
func UserHeader(user nats.Header) (nats.Header, error) {
	h := nats.Header{}
	for k, v := range user {
		l := strings.ToLower(k)
		if strings.HasPrefix(l, "protonats-") || strings.HasPrefix(l, "nats-") {
			return nil, fmt.Errorf("header %q is reserved", k)
		}
		h[k] = slices.Clone(v)
	}
	return h, nil
}

func truncate(s string, n int) string {
	if len(s) > n {
		return strings.ToValidUTF8(s[:n], "")
	}
	return s
}

// Truncate shortens s to at most n bytes without splitting a character.
func Truncate(s string, n int) string { return truncate(s, n) }
