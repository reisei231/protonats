package cli

import (
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"

	protosrc "github.com/reisei231/protonats/proto"
)

var moduleLine = regexp.MustCompile(`(?m)^module\s+"?([^\s"]+)"?`)

func runInit(env Env, args []string) error {
	set := flag.NewFlagSet("protonats init", flag.ContinueOnError)
	set.SetOutput(env.Stderr)
	module := set.String("module", "", "Go module path for go_package; by default the one in go.mod")
	if err := parse(set, args); err != nil {
		return err
	}
	if set.NArg() > 1 {
		return fmt.Errorf("%w: expected one directory; flags come before it", errUsage)
	}
	dir := "."
	if set.NArg() == 1 {
		dir = set.Arg(0)
	}
	if *module == "" {
		if b, err := os.ReadFile(filepath.Join(dir, "go.mod")); err == nil {
			if m := moduleLine.FindSubmatch(b); m != nil {
				*module = string(m[1])
			}
		}
	}
	if *module == "" {
		return errors.New("there is no go.mod; run go mod init first or set --module")
	}

	// The copied options belong to the tool and follow its version.
	err := fs.WalkDir(protosrc.FS, ".", func(name string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		body, err := protosrc.FS.ReadFile(name)
		if err != nil {
			return err
		}
		return write(env, filepath.Join(dir, "third_party", filepath.FromSlash(name)), body, true)
	})
	if err != nil {
		return err
	}
	for _, f := range [][2]string{
		{"buf.yaml", bufYAML},
		{"buf.gen.yaml", bufGenYAML},
		{"protonats.yaml", configYAML},
	} {
		if err := write(env, filepath.Join(dir, f[0]), []byte(f[1]), false); err != nil {
			return err
		}
	}
	// An example only makes sense in a project without contracts.
	if _, err := os.Stat(filepath.Join(dir, "proto")); errors.Is(err, fs.ErrNotExist) {
		body := strings.ReplaceAll(greeterProto, "MODULE", *module)
		if err := write(env, filepath.Join(dir, filepath.FromSlash(path.Join("proto", "greeter", "v1", "greeter.proto"))), []byte(body), false); err != nil {
			return err
		}
	}
	fmt.Fprintln(env.Stdout, "next: buf generate && go mod tidy")
	return nil
}

func write(env Env, name string, body []byte, overwrite bool) error {
	old, err := os.ReadFile(name)
	switch {
	case err == nil && (string(old) == string(body) || !overwrite):
		fmt.Fprintln(env.Stdout, "kept   ", name)
		return nil
	case err != nil && !errors.Is(err, fs.ErrNotExist):
		return err
	}
	if err := os.MkdirAll(filepath.Dir(name), 0o755); err != nil {
		return err
	}
	if err := os.WriteFile(name, body, 0o644); err != nil {
		return err
	}
	fmt.Fprintln(env.Stdout, "written", name)
	return nil
}

const bufYAML = `version: v2
modules:
  - path: proto
  # The Protonats options, refreshed by protonats init.
  - path: third_party
lint:
  use: [STANDARD]
  ignore: [third_party]
`

const bufGenYAML = `version: v2
inputs:
  - directory: proto
plugins:
  - local: protoc-gen-go
    out: gen
    opt: [paths=source_relative]
  - local: protoc-gen-go-protonats
    out: gen
    opt: [paths=source_relative]
  # Documentation: asyncapi.yaml, topology.json, subjects.md.
  # - local: protoc-gen-protonats-asyncapi
  #   out: docs
  #   strategy: all
  #   opt: [title=My API, version=1.0.0]
`

const configYAML = `# Read with protonats.WithConfig("protonats.yaml").
protonats:
  topology:
    mode: manual # auto, validate or manual
`

const greeterProto = `syntax = "proto3";

package greeter.v1;

option go_package = "MODULE/gen/greeter/v1;greeterv1";

service GreeterService {
  rpc Greet(GreetRequest) returns (GreetResponse);
}

message GreetRequest {
  string name = 1;
}

message GreetResponse {
  string text = 1;
}
`
