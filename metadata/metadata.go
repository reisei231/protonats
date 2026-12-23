// Package metadata carries request-scoped values across process boundaries.
//
// Outgoing metadata is sent only when it is set explicitly: incoming metadata
// is never forwarded to further calls. Request and correlation IDs and the W3C
// trace context are handled separately; the correlation ID and the trace
// context do propagate.
//
// Incoming values are chosen by the peer. Do not treat them as an
// authenticated identity.
package metadata

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"strings"
)

// MD maps lower-case keys to values. Keys may contain letters, digits, '-', '_'
// and '.'.
type MD map[string][]string

// Pairs builds MD from alternating keys and values. A trailing key without a
// value gets an empty value.
func Pairs(kv ...string) MD {
	md := MD{}
	for i := 0; i < len(kv); i += 2 {
		v := ""
		if i+1 < len(kv) {
			v = kv[i+1]
		}
		md.Append(kv[i], v)
	}
	return md
}

// Get returns the first value of key, or "".
func (m MD) Get(key string) string {
	if v := m[strings.ToLower(key)]; len(v) > 0 {
		return v[0]
	}
	return ""
}

// Append adds values to key.
func (m MD) Append(key string, values ...string) {
	key = strings.ToLower(key)
	m[key] = append(m[key], values...)
}

// Clone returns a deep copy.
func (m MD) Clone() MD {
	out := make(MD, len(m))
	for k, v := range m {
		out[k] = append([]string(nil), v...)
	}
	return out
}

type (
	outgoingKey struct{}
	incomingKey struct{}
	callKey     struct{}
)

// AppendOutgoing returns a context whose outgoing metadata also contains kv.
func AppendOutgoing(ctx context.Context, kv ...string) context.Context {
	md := Outgoing(ctx).Clone()
	for k, v := range Pairs(kv...) {
		md.Append(k, v...)
	}
	return context.WithValue(ctx, outgoingKey{}, md)
}

// Outgoing returns the metadata to send. Do not modify it.
func Outgoing(ctx context.Context) MD {
	md, _ := ctx.Value(outgoingKey{}).(MD)
	return md
}

// NewIncoming returns a context with received metadata. Handlers normally get
// such a context from the runtime; tests may build one.
func NewIncoming(ctx context.Context, md MD) context.Context {
	return context.WithValue(ctx, incomingKey{}, md)
}

// Incoming returns the metadata received with the current request or event. Do
// not modify it.
func Incoming(ctx context.Context) MD {
	md, _ := ctx.Value(incomingKey{}).(MD)
	return md
}

// Call identifies the current request or event.
type Call struct {
	// RequestID is shared by all attempts of one call.
	RequestID string
	// CorrelationID is shared by all calls and events caused by one operation.
	CorrelationID string
	// TraceParent and TraceState are W3C Trace Context values.
	TraceParent string
	TraceState  string
	// Attempt is the RPC attempt number, starting with 1; 0 for events.
	Attempt int
}

// WithCall returns a context that carries c.
func WithCall(ctx context.Context, c Call) context.Context {
	return context.WithValue(ctx, callKey{}, c)
}

// CallFrom returns the identity of the current request or event.
func CallFrom(ctx context.Context) Call {
	c, _ := ctx.Value(callKey{}).(Call)
	return c
}

// WithCorrelationID sets the correlation ID for outgoing calls and events.
func WithCorrelationID(ctx context.Context, id string) context.Context {
	c := CallFrom(ctx)
	c.CorrelationID = id
	return WithCall(ctx, c)
}

// WithTraceContext sets the W3C trace context for outgoing calls and events.
func WithTraceContext(ctx context.Context, parent, state string) context.Context {
	c := CallFrom(ctx)
	c.TraceParent, c.TraceState = parent, state
	return WithCall(ctx, c)
}

// NewID returns a random 128-bit identifier in hexadecimal form.
func NewID() string {
	var b [16]byte
	_, _ = rand.Read(b[:]) // crypto/rand.Read never fails
	return hex.EncodeToString(b[:])
}
