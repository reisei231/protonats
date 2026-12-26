package integration

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bufbuild/protocompile"
	"github.com/bufbuild/protocompile/protoutil"
	"google.golang.org/protobuf/compiler/protogen"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/pluginpb"

	"github.com/reisei231/protonats/internal/generator"
)

var importPaths = []string{"../proto", "../examples/quickstart/proto", "../examples/orders/proto", "../examples/billing/proto", "proto"}

// generate compiles files and runs protoc-gen-go-protonats.
func generate(t testing.TB, sources map[string]string, param string, files ...string) *pluginpb.CodeGeneratorResponse {
	t.Helper()
	return runPlugin(t, generator.Generate, sources, param, files...)
}

func runPlugin(t testing.TB, run func(*protogen.Plugin) error, sources map[string]string, param string, files ...string) *pluginpb.CodeGeneratorResponse {
	t.Helper()
	p, err := protogen.Options{}.New(request(t, sources, param, files...))
	must(t, err)
	if err := run(p); err != nil {
		p.Error(err)
	}
	return p.Response()
}

// request compiles files, taken from sources or importPaths, to what protoc
// sends to a plugin.
func request(t testing.TB, sources map[string]string, param string, files ...string) *pluginpb.CodeGeneratorRequest {
	t.Helper()
	disk := &protocompile.SourceResolver{ImportPaths: importPaths}
	c := protocompile.Compiler{
		Resolver:       protocompile.WithStandardImports(protocompile.CompositeResolver{&protocompile.SourceResolver{Accessor: protocompile.SourceAccessorFromMap(sources)}, disk}),
		SourceInfoMode: protocompile.SourceInfoStandard,
	}
	out, err := c.Compile(context.Background(), files...)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	req := &pluginpb.CodeGeneratorRequest{FileToGenerate: files, Parameter: proto.String(param)}
	seen := map[string]bool{}
	var add func(protoreflect.FileDescriptor)
	add = func(f protoreflect.FileDescriptor) {
		if seen[f.Path()] {
			return
		}
		seen[f.Path()] = true
		for i := range f.Imports().Len() {
			add(f.Imports().Get(i).FileDescriptor)
		}
		req.ProtoFile = append(req.ProtoFile, protoutil.ProtoFromFileDescriptor(f))
	}
	for _, f := range out {
		add(f)
	}
	b, err := proto.Marshal(req) // as protoc would send it
	must(t, err)
	req = &pluginpb.CodeGeneratorRequest{}
	must(t, proto.Unmarshal(b, req))
	return req
}

// The checked-in code of the examples and fixtures is the golden output.
func TestGolden(t *testing.T) {
	for file, dir := range map[string]string{
		"users/v1/users.proto":       "../examples/quickstart/gen",
		"orders/v1/events.proto":     "../examples/orders/gen",
		"billing/v1/service.proto":   "../examples/billing/gen",
		"fixtures/v1/fixtures.proto": "gen",
	} {
		resp := generate(t, nil, "paths=source_relative", file)
		if resp.Error != nil {
			t.Fatalf("%s: %s", file, resp.GetError())
		}
		want, err := filepath.Glob(filepath.Join(dir, filepath.Dir(file), "*_protonats*.pb.go"))
		must(t, err)
		if len(want) != len(resp.File) {
			t.Errorf("%s: %d files generated, %d checked in", file, len(resp.File), len(want))
		}
		for _, f := range resp.File {
			golden, err := os.ReadFile(filepath.Join(dir, f.GetName()))
			must(t, err)
			if !bytes.Equal(golden, []byte(f.GetContent())) {
				t.Errorf("%s differs from the generator's output; run task generate", f.GetName())
			}
		}
		again := generate(t, nil, "paths=source_relative", file)
		if !proto.Equal(resp, again) {
			t.Errorf("%s: the output is not deterministic", file)
		}
	}
}

func TestGeneratorParameters(t *testing.T) {
	src := map[string]string{"a.proto": `syntax = "proto3"; package a; message M {} service S { rpc Do(M) returns (M); }`,
		"b.proto": `syntax = "proto3"; package b; message M {}`}
	resp := generate(t, src, "Ma.proto=example.com/x/a;apb", "a.proto")
	if resp.Error != nil || len(resp.File) != 1 || resp.File[0].GetName() != "example.com/x/a/a_protonats.pb.go" || !strings.Contains(resp.File[0].GetContent(), "package apb") {
		t.Errorf("M mapping: %v", resp)
	}
	resp = generate(t, src, "Mb.proto=example.com/x/b", "b.proto")
	if resp.Error != nil || len(resp.File) != 0 {
		t.Errorf("a file without services and events must produce no output: %v", resp)
	}
	if resp.GetSupportedFeatures()&uint64(pluginpb.CodeGeneratorResponse_FEATURE_PROTO3_OPTIONAL) == 0 || resp.GetMaximumEdition() < int32(descriptorpb.Edition_EDITION_2023) {
		t.Error("proto3 optional and edition 2023 must be supported")
	}
}

func TestGeneratorDiagnostics(t *testing.T) {
	const stream = `option (protonats.v1.stream) = {name: "S" subjects: "s.>"};
option (protonats.v1.stream) = {name: "D" subjects: "d.>"};
`
	event := func(o string) string {
		return `message E { option (protonats.v1.event) = {` + o + `}; }`
	}
	consumer := func(o string) string {
		return stream + `service X { rpc C(M) returns (google.protobuf.Empty) { option (protonats.v1.consumer) = {` + o + `}; } }`
	}
	js := `stream: "S" subject: "s.a" durable: "c" `
	rpc := func(o string) string {
		return `service X { rpc R(M) returns (M) { option (protonats.v1.rpc) = {` + o + `}; } }`
	}
	for _, c := range []struct{ name, body, want string }{
		{"client streaming", `service X { rpc R(stream M) returns (M); }`, "t.proto:7:13: t.X.R: client streaming is not supported (planned after v1.1)"},
		{"stream retry", `service X { rpc R(M) returns (stream M) { option (protonats.v1.rpc) = {idempotent: true retry: {max_attempts: 2}}; } }`, "retry settings apply to unary methods only"},
		{"stream without queue group", `service X { option (protonats.v1.service) = {queue_group: ""}; rpc R(M) returns (stream M); }`, "needs a queue_group"},
		{"stream window", `service X { rpc R(M) returns (stream M) { option (protonats.v1.rpc) = {stream_window: 0}; } }`, "stream_window must be between"},
		{"idle timeout", `service X { rpc R(M) returns (stream M) { option (protonats.v1.rpc) = {idle_timeout: {nanos: 1}}; } }`, "idle_timeout must be between"},
		{"window on unary", rpc(`stream_window: 5`), "apply to server streaming methods only"},
		{"stream consumer", `service X { rpc R(M) returns (stream google.protobuf.Empty) { option (protonats.v1.consumer) = {subject: "a"}; } }`, "must not return a stream"},
		{"bidi", `service X { rpc R(stream M) returns (stream M); }`, "bidirectional streaming is not supported"},
		{"template field", event(`subject: "orders.{id}.created"`), "t.E has no field id"},
		{"template token", event(`subject: "orders.x-{id}"`), "must be a whole token"},
		{"template type", `message E { option (protonats.v1.event) = {subject: "a.{f}"}; double f = 1; }`, "has type double"},
		{"template list", `message E { option (protonats.v1.event) = {subject: "a.{f}"}; repeated string f = 1; }`, "is repeated"},
		{"template outside stream", stream + `message E { option (protonats.v1.event) = {stream: "S" subject: "{f}.a"}; string f = 1; }`, "does not capture subject"},
		{"rpc template", rpc(`subject: "a.{id}"`), "only the subject of an event may have field references"},
		{"consumer template", consumer(`subject: "a.{id}"`), "subscribe with wildcards"},
		{"event wildcard", event(`subject: "orders.*"`), "must not contain wildcards"},
		{"event without subject", event(`transport: CORE`), "subject is empty"},
		{"event without stream", event(`transport: JETSTREAM subject: "a"`), "requires stream"},
		{"core with stream", event(`transport: CORE stream: "S" subject: "a"`), "does not apply to transport CORE"},
		{"undeclared stream", event(`stream: "NOPE" subject: "a"`), `stream "NOPE" is not declared`},
		{"stream misses subject", stream + event(`stream: "S" subject: "a"`), "does not capture subject"},
		{"both options", `service X { rpc R(M) returns (google.protobuf.Empty) { option (protonats.v1.rpc) = {}; option (protonats.v1.consumer) = {subject: "a"}; } }`, "mutually exclusive"},
		{"consumer output", `service X { rpc R(M) returns (M) { option (protonats.v1.consumer) = {subject: "a"}; } }`, "must return google.protobuf.Empty"},
		{"consumer without subject", consumer(``), "subject is required"},
		{"core with durable", consumer(`subject: "a" durable: "x"`), "durable applies to JetStream only"},
		{"core with explicit zero", consumer(`subject: "a" max_ack_pending: 0`), "max_ack_pending applies to JetStream only"},
		{"no durable", consumer(`stream: "S" subject: "s.a"`), "requires durable"},
		{"filter outside stream", consumer(`stream: "S" subject: "x" durable: "c"`), "does not capture subject"},
		{"queue group", consumer(js + `queue_group: "q"`), "applies to Core consumers only"},
		{"finite max_deliver with dlq", consumer(js + `max_deliver: 5 max_processing_attempts: 5 dead_letter: {stream: "D" subject: "d.a"}`), "requires max_deliver: -1"},
		{"dlq without attempts", consumer(js + `dead_letter: {stream: "D" subject: "d.a"}`), "positive max_processing_attempts"},
		{"dlq loop", consumer(js + `max_processing_attempts: 5 dead_letter: {stream: "S" subject: "s.a"}`), "back to the same consumer"},
		{"dlq stream", consumer(js + `max_processing_attempts: 5 dead_letter: {stream: "Q" subject: "d.a"}`), `dead_letter.stream "Q" is not declared`},
		{"ack_wait zero", consumer(js + `ack_wait: {}`), "ack_wait must be positive"},
		{"heartbeat", consumer(js + `ack_wait: {seconds: 5} in_progress_interval: {seconds: 5}`), "shorter than ack_wait"},
		{"batch zero", consumer(js + `batch_size: 0`), "batch_size must be at least 1"},
		{"retry", rpc(`retry: {max_attempts: 3}`), "requires idempotent"},
		{"timeout", rpc(`timeout: {seconds: -1}`), "timeout must be positive"},
		{"bad duration", rpc(`timeout: {seconds: 1 nanos: -1}`), "timeout: "},
		{"rpc wildcard", rpc(`subject: "a.*"`), "must not contain wildcards"},
		{"rpc in stream", stream + rpc(`subject: "s.x"`), "captured by stream S"},
		{"rpc duplicate", rpc(`subject: "a"`) + ` service Y { rpc R(M) returns (M) { option (protonats.v1.rpc) = {subject: "a"}; } }`, "already used by t.X.R"},
		{"durable duplicate", stream + `service X {
			rpc A(M) returns (google.protobuf.Empty) { option (protonats.v1.consumer) = {` + js + `}; }
			rpc B(M) returns (google.protobuf.Empty) { option (protonats.v1.consumer) = {` + js + `}; } }`, `durable "c" of stream S is already used by t.X.A`},
		{"shared queue group", `service X {
			rpc A(M) returns (google.protobuf.Empty) { option (protonats.v1.consumer) = {subject: "a.*"}; }
			rpc B(M) returns (google.protobuf.Empty) { option (protonats.v1.consumer) = {subject: "a.b"}; } }`, "would reach only one of them"},
		{"go name", `message XNATSClient {} service X { rpc R(M) returns (M); }`, "Go name XNATSClient collides"},
		{"stream limits", `option (protonats.v1.stream) = {name: "S" subjects: "s" max_age: {seconds: 1} duplicate_window: {seconds: 2}};`, "must not exceed max_age"},
		{"stream twice", `option (protonats.v1.stream) = {name: "S" subjects: "s"}; option (protonats.v1.stream) = {name: "S" subjects: "t"};`, "different settings"},
	} {
		src := `syntax = "proto3";
package t;
import "protonats/v1/options.proto";
import "google/protobuf/empty.proto";
option go_package = "example.com/t";
message M { google.protobuf.Empty e = 1; protonats.v1.RetryPolicy r = 2; }
` + c.body
		resp := generate(t, map[string]string{"t.proto": src}, "", "t.proto")
		if !strings.Contains(resp.GetError(), c.want) || !strings.HasPrefix(resp.GetError(), "t.proto") {
			t.Errorf("%s: error %q, want %q with the file name", c.name, resp.GetError(), c.want)
		}
		if len(resp.File) != 0 {
			t.Errorf("%s: files were generated despite the error", c.name)
		}
	}
}
