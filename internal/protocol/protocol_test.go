package protocol

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/reisei231/protonats/metadata"
	"github.com/reisei231/protonats/status"
)

var update = flag.Bool("update", false, "rewrite the golden files")

// wire renders a message as it travels in an HPUB/HMSG frame. Header lines are
// sorted, as nats.go does.
func wire(m *nats.Msg) []byte {
	var b bytes.Buffer
	b.WriteString("NATS/1.0\r\n")
	for _, k := range slices.Sorted(maps.Keys(m.Header)) {
		for _, v := range m.Header[k] {
			b.WriteString(k + ": " + v + "\r\n")
		}
	}
	b.WriteString("\r\n")
	b.Write(m.Data)
	return b.Bytes()
}

// The golden files freeze protocol version 1. A difference breaks peers that
// are already deployed.
func TestWireGolden(t *testing.T) {
	ctx := metadata.AppendOutgoing(context.Background(), "tenant", "north 1%", "tenant", "ü")
	ctx = metadata.WithTraceContext(metadata.WithCorrelationID(ctx, "corr-1"), "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", "k=v")
	body, err := proto.Marshal(wrapperspb.String("42"))
	if err != nil {
		t.Fatal(err)
	}
	request := nats.Header{HeaderTimeout: {FormatTimeout(3 * time.Second)}, HeaderAttempt: {"1"}}
	if err := WriteContext(ctx, request, "req-1"); err != nil {
		t.Fatal(err)
	}
	event := nats.Header{}
	if err := EventHeader(ctx, event, "req-2", wrapperspb.String("42")); err != nil {
		t.Fatal(err)
	}
	failure, err := status.New(status.NotFound, "no such user\n100%").WithDetails(durationpb.New(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	params := StreamParams{Window: 64, Idle: 15 * time.Second}
	open := nats.Header{HeaderStream: {FrameOpen}}
	params.Write(open)
	if err := WriteContext(context.Background(), open, "req-3"); err != nil {
		t.Fatal(err)
	}
	accept := nats.Header{HeaderRequestID: {"req-3"}, HeaderStreamControl: {"_INBOX.ctl.s1"}}
	params.Write(accept)
	MarkFrame(accept, FrameAccept, "s1", 0)
	frame := func(m *nats.Msg, kind string, seq uint64) *nats.Msg {
		if m.Header == nil {
			m.Header = nats.Header{}
		}
		MarkFrame(m.Header, kind, "s1", seq)
		return m
	}
	for name, m := range map[string]*nats.Msg{
		"stream-open":      {Header: open, Data: body},
		"stream-accept":    {Header: accept},
		"stream-data":      frame(&nats.Msg{Data: body}, FrameData, 1),
		"stream-ack":       frame(&nats.Msg{}, FrameAck, 1),
		"stream-heartbeat": frame(&nats.Msg{}, FrameHeartbeat, 1),
		"stream-cancel":    frame(&nats.Msg{}, FrameCancel, 0),
		"stream-end":       frame(SuccessResponse("req-3", nil), FrameEnd, 1),
		"stream-end-error": frame(ErrorResponse("req-3", failure), FrameEnd, 1),
		"request":          {Header: request, Data: body},
		"event":            {Header: event, Data: body},
		"response":         SuccessResponse("req-1", body),
		"error":            ErrorResponse("req-1", failure),
	} {
		path := filepath.Join("testdata", name+".bin")
		if *update {
			if err := os.WriteFile(path, wire(m), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		want, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if got := wire(m); !bytes.Equal(got, want) {
			t.Errorf("%s:\ngot  %q\nwant %q", name, got, want)
		}
	}
}

func TestRoundTrip(t *testing.T) {
	ctx := metadata.AppendOutgoing(context.Background(), "k", "a\r\nb: c", "k", "")
	h := nats.Header{}
	if err := WriteContext(ctx, h, "id"); err != nil {
		t.Fatal(err)
	}
	if v := h.Get(HeaderMetaPrefix + "k"); strings.ContainsAny(v, "\r\n") {
		t.Errorf("line breaks reach the wire: %q", v)
	}
	in, err := ReadContext(context.Background(), h)
	if err != nil {
		t.Fatal(err)
	}
	if got := metadata.Incoming(in)["k"]; !slices.Equal(got, []string{"a\r\nb: c", ""}) {
		t.Errorf("metadata %q", got)
	}
	if c := metadata.CallFrom(in); c.RequestID != "id" || c.CorrelationID != "id" {
		t.Errorf("call %+v", c)
	}
	big := metadata.AppendOutgoing(context.Background(), "k", strings.Repeat("x", MaxHeaderBytes))
	if WriteContext(big, nats.Header{}, "id") == nil {
		t.Error("oversized metadata was accepted")
	}
	if _, err := ReadContext(context.Background(), nats.Header{HeaderVersion: {"2"}}); !errors.Is(err, ErrVersion) {
		t.Errorf("unknown version: %v", err)
	}
	if ctx, err := ReadContext(context.Background(), nats.Header{HeaderTraceParent: {"junk"}}); err != nil || metadata.CallFrom(ctx).TraceParent != "" {
		t.Error("an invalid trace context must be ignored")
	}
	if _, err := UserHeader(nats.Header{"protonats-x": {"1"}}); err == nil {
		t.Error("a reserved header was accepted")
	}
}

func FuzzEscape(f *testing.F) {
	f.Add("a b%\n")
	f.Add("%4")
	f.Fuzz(func(t *testing.T, s string) {
		_, _ = Unescape(s) // must not panic
		e := Escape(s)
		if got, err := Unescape(e); err != nil || got != s {
			t.Fatalf("%q -> %q -> %q, %v", s, e, got, err)
		}
	})
}

func FuzzReadContext(f *testing.F) {
	f.Add("1", "id", "3000", "1", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", "x", "%20")
	f.Fuzz(func(t *testing.T, version, id, timeout, attempt, trace, key, value string) {
		h := nats.Header{HeaderVersion: {version}, HeaderRequestID: {id}, HeaderTimeout: {timeout}, HeaderAttempt: {attempt}, HeaderTraceParent: {trace}, HeaderMetaPrefix + key: {value}}
		if d, err := ReadTimeout(h); err == nil && d < 0 {
			t.Fatalf("negative timeout %v from %q", d, timeout)
		}
		ctx, err := ReadContext(context.Background(), h)
		if err != nil {
			return
		}
		if err := WriteContext(ctx, nats.Header{}, metadata.CallFrom(ctx).RequestID); err != nil {
			t.Fatalf("accepted identity cannot be forwarded: %v", err)
		}
	})
}

func FuzzReadResponse(f *testing.F) {
	f.Add("1", "5", "no%20user", []byte{})
	f.Add("1", "0", "", []byte{8, 1})
	f.Fuzz(func(t *testing.T, version, code, message string, body []byte) {
		_, err := ReadResponse(&nats.Msg{Header: nats.Header{HeaderVersion: {version}, HeaderStatus: {code}, HeaderMessage: {message}}, Data: body})
		if err != nil && status.CodeOf(err) == status.OK {
			t.Fatal("an error claims success")
		}
	})
}

func TestStreamParams(t *testing.T) {
	read := func(window, idle string) (StreamParams, error) {
		return ReadStreamParams(nats.Header{HeaderStreamWindow: {window}, HeaderStreamIdle: {idle}})
	}
	if p, err := read("4000000000", "1"); err != nil || p.Window != MaxStreamWindow || p.Idle != MinStreamIdle {
		t.Errorf("%+v %v", p, err)
	}
	if p, err := read("1", "4000000000"); err != nil || p.Window != 1 || p.Idle != MaxStreamIdle {
		t.Errorf("%+v %v", p, err)
	}
	for _, c := range [][2]string{{"", "1"}, {"1", ""}, {"0", "1"}, {"1", "0"}, {"-1", "1"}, {"1", "x"}} {
		if _, err := read(c[0], c[1]); err == nil {
			t.Errorf("%q must be refused", c)
		}
	}
}

func FuzzReadStream(f *testing.F) {
	f.Add("64", "15000", "1")
	f.Fuzz(func(t *testing.T, window, idle, seq string) {
		p, err := ReadStreamParams(nats.Header{HeaderStreamWindow: {window}, HeaderStreamIdle: {idle}})
		if err == nil && (p.Window < 1 || p.Window > MaxStreamWindow || p.Idle < MinStreamIdle || p.Idle > MaxStreamIdle) {
			t.Fatalf("parameters outside of the limits: %+v", p)
		}
		_, _ = ReadSeq(nats.Header{HeaderStreamSeq: {seq}})
	})
}
