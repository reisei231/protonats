package integration

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"go.yaml.in/yaml/v3"
	"google.golang.org/protobuf/compiler/protogen"

	"github.com/reisei231/protonats/internal/generator"
)

func docs(p *protogen.Plugin) error {
	return generator.GenerateDocs(p, generator.DocsOptions{Title: "Protonats fixtures", Version: "1.0.0"})
}

func asyncAPISchema(t *testing.T) *jsonschema.Schema {
	t.Helper()
	f, err := os.Open("testdata/asyncapi/schema-3.0.0.json")
	must(t, err)
	defer f.Close()
	doc, err := jsonschema.UnmarshalJSON(f)
	must(t, err)
	c := jsonschema.NewCompiler()
	must(t, c.AddResource("asyncapi.json", doc))
	s, err := c.Compile("asyncapi.json")
	must(t, err)
	return s
}

// validateAsyncAPI checks a document against the official schema and resolves
// its references.
func validateAsyncAPI(t *testing.T, body string) map[string]any {
	t.Helper()
	var raw any
	must(t, yaml.Unmarshal([]byte(body), &raw))
	b, err := json.Marshal(raw)
	must(t, err)
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(b))
	must(t, err)
	if err := asyncAPISchema(t).Validate(doc); err != nil {
		t.Errorf("the document violates the AsyncAPI schema: %v", err)
	}
	root := doc.(map[string]any)
	var walk func(any)
	walk = func(v any) {
		switch v := v.(type) {
		case []any:
			for _, x := range v {
				walk(x)
			}
		case map[string]any:
			if ref, ok := v["$ref"].(string); ok {
				var at any = root
				for _, p := range strings.Split(strings.TrimPrefix(ref, "#/"), "/") {
					m, _ := at.(map[string]any)
					at = m[p]
				}
				if at == nil {
					t.Errorf("broken reference %s", ref)
				}
			}
			for _, x := range v {
				walk(x)
			}
		}
	}
	walk(root)
	return root
}

func TestDocsGolden(t *testing.T) {
	files := []string{"billing/v1/service.proto", "fixtures/v1/fixtures.proto", "orders/v1/events.proto", "users/v1/users.proto"}
	resp := runPlugin(t, docs, nil, "", files...)
	if resp.Error != nil || len(resp.File) != 3 {
		t.Fatal(resp.GetError(), len(resp.File))
	}
	for _, f := range resp.File {
		golden, err := os.ReadFile(filepath.Join("testdata/asyncapi", f.GetName()))
		must(t, err)
		if string(golden) != f.GetContent() {
			t.Errorf("%s differs from the generator's output; run task generate", f.GetName())
			if dir := os.Getenv("PROTONATS_TEST_OUTPUT"); dir != "" {
				must(t, os.WriteFile(filepath.Join(dir, f.GetName()), []byte(f.GetContent()), 0o600))
			}
		}
		if f.GetName() == "asyncapi.yaml" {
			validateAsyncAPI(t, f.GetContent())
		}
	}
}

func TestDocsDetails(t *testing.T) {
	src := map[string]string{"a.proto": `syntax = "proto3"; package a; option go_package = "example.com/a";
import "protonats/v1/options.proto"; import "google/protobuf/empty.proto"; import "google/protobuf/timestamp.proto";
message Part { string id = 1; }
// Tree refers to itself.
message Tree {
  option (protonats.v1.event) = {subject: "t.{part.id}.{part_id}.{part_id}"};
  Part part = 1; string part_id = 2; repeated Tree children = 3; map<string, Kind> kinds = 4;
  oneof x { int64 big = 5; bytes raw = 6; } google.protobuf.Timestamp at = 7; double d = 8;
}
enum Kind { KIND_UNSPECIFIED = 0; }
service S { rpc C(Tree) returns (google.protobuf.Empty) { option (protonats.v1.consumer) = {}; } }`,
		"b.proto": `syntax = "proto3"; package b; option go_package = "example.com/b"; message M {}`}
	resp := runPlugin(t, docs, src, "", "a.proto")
	if resp.Error != nil {
		t.Fatal(resp.GetError())
	}
	for _, f := range resp.File {
		if f.GetName() != "asyncapi.yaml" {
			continue
		}
		root := validateAsyncAPI(t, f.GetContent())
		ch := root["channels"].(map[string]any)["a.Tree"].(map[string]any)
		if ch["address"] != "t.{part_id}.{part_id_}.{part_id_}" || len(ch["parameters"].(map[string]any)) != 2 {
			t.Errorf("parameters with equal names: %v", ch)
		}
		if op := root["operations"].(map[string]any)["a.S.C"].(map[string]any); op["channel"].(map[string]any)["$ref"] != "#/channels/a.Tree" {
			t.Errorf("the consumer has another channel than the event: %v", op)
		}
		if len(root["channels"].(map[string]any)) != 1 {
			t.Errorf("channels: %v", root["channels"])
		}
	}
	if resp := runPlugin(t, docs, src, "", "b.proto"); resp.Error != nil || len(resp.File) != 0 {
		t.Errorf("a file without contracts must produce no output: %v", resp)
	}
}
