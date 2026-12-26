package integration

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/reisei231/protonats/internal/cli"
	"github.com/reisei231/protonats/internal/generator"
)

func protonatsCLI(t *testing.T, args ...string) (code int, stdout, stderr string) {
	t.Helper()
	var out, errOut bytes.Buffer
	code = cli.Run(testCtx(t), cli.Env{Stdout: &out, Stderr: &errOut, Environ: os.Environ(), Version: "v-test"}, args)
	return code, out.String(), errOut.String()
}

// descriptors writes a descriptor set that contains only files as targets.
func descriptors(t *testing.T, sources map[string]string, files ...string) string {
	t.Helper()
	req := request(t, sources, "", files...)
	set := &descriptorpb.FileDescriptorSet{}
	for _, f := range req.ProtoFile {
		target := false
		for _, name := range files {
			target = target || f.GetName() == name
		}
		if !target { // the marker of a Buf image: field 8042 {1: true}
			f.ProtoReflect().SetUnknown([]byte{0xd2, 0xf6, 0x03, 0x02, 0x08, 0x01})
		}
		set.File = append(set.File, f)
	}
	b, err := proto.Marshal(set)
	must(t, err)
	name := filepath.Join(t.TempDir(), "set.binpb")
	must(t, os.WriteFile(name, b, 0o600))
	return name
}

func TestCLIContracts(t *testing.T) {
	billing := descriptors(t, nil, "billing/v1/service.proto")
	code, out, errOut := protonatsCLI(t, "inspect", "--descriptor-set", billing, "--format", "json")
	var sum generator.Summary
	if code != 0 || json.Unmarshal([]byte(out), &sum) != nil {
		t.Fatal(code, out, errOut)
	}
	// ORDERS is declared in an imported file, so billing does not own it.
	if len(sum.Services) != 1 || len(sum.Topology.Streams) != 1 || len(sum.Topology.ExternalStreams) != 1 || sum.Topology.ExternalStreams[0].Name != "ORDERS" || len(sum.Topology.Buckets) != 1 {
		t.Errorf("%+v", sum)
	}
	code, out, _ = protonatsCLI(t, "topology", "show", "--descriptor-set", billing)
	if code != 0 || !strings.Contains(out, "external stream ORDERS") || !strings.Contains(out, "managed consumer ORDERS/billing-orders") {
		t.Error(code, out)
	}

	conf := func(body string) string {
		name := filepath.Join(t.TempDir(), "c.yaml")
		must(t, os.WriteFile(name, []byte("protonats:\n  services:\n    billing.v1.BillingService:\n"+body), 0o600))
		return name
	}
	for _, c := range []struct {
		name, config string
		code         int
		want         string
	}{
		{"valid", "      consumers: {ProcessOrder: {ack_wait: 90s}}\n", 0, "ok"},
		{"unknown name", "      consumers: {ProcesOrder: {ack_wait: 90s}}\n", 1, `no consumer "ProcesOrder"`},
		{"bad value", "      consumers: {ProcessOrder: {batch_size: 0}}\n", 1, "batch_size must be at least 1"},
		{"bad rpc value", "      methods: {GetInvoice: {timeout: -1s}}\n", 1, "billing.v1.BillingService.GetInvoice: timeout must be positive"},
		{"bad core value", "      consumers: {TrackView: {concurrency: 0}}\n", 1, "concurrency must be at least 1"},
	} {
		code, out, errOut := protonatsCLI(t, "validate", "--descriptor-set", billing, "--config", conf(c.config))
		if code != c.code || !strings.Contains(out+errOut, c.want) {
			t.Errorf("%s: %d %s%s", c.name, code, out, errOut)
		}
	}
	code, out, _ = protonatsCLI(t, "topology", "show", "--format", "json", "--descriptor-set", billing, "--config", conf("      consumers: {ProcessOrder: {ack_wait: 90s}}\n"))
	if code != 0 || !strings.Contains(out, `"ack_wait": "1m30s"`) {
		t.Errorf("the configuration is not applied: %s", out)
	}
	t.Setenv("PROTONATS_SERVICES__BILLING_V1_BILLINGSERVICE__CONSUMERS__PROCESSORDER__TYPO", "1")
	if code, _, errOut := protonatsCLI(t, "validate", "--env", "--descriptor-set", billing); code != 1 || !strings.Contains(errOut, "unknown environment variable") {
		t.Error(code, errOut)
	}

	// Without go_package, and with a broken option.
	plain := descriptors(t, map[string]string{"x/a.proto": `syntax = "proto3"; package x; message M {} service S { rpc Do(M) returns (stream M); }`}, "x/a.proto")
	if code, out, errOut := protonatsCLI(t, "inspect", "--descriptor-set", plain); code != 0 || !strings.Contains(out, "stream   Do: rpc.x.S.Do") {
		t.Error(code, out, errOut)
	}
	bad := descriptors(t, map[string]string{"b.proto": `syntax = "proto3"; package x; message M {} service S { rpc Do(stream M) returns (M); }`}, "b.proto")
	if code, _, errOut := protonatsCLI(t, "validate", "--descriptor-set", bad); code != 1 || !strings.Contains(errOut, "b.proto:1:") {
		t.Error(code, errOut)
	}
}

func TestCLIUsage(t *testing.T) {
	for _, c := range []struct {
		args string
		code int
		want string
	}{
		{"", 2, "a command is required"},
		{"nope", 2, `unknown command "nope"`},
		{"topology", 2, "expected topology"},
		{"topology drop", 2, "unknown command"},
		{"inspect a b", 2, "expected one input"},
		{"inspect --nope", 2, "not defined"},
		{"inspect --descriptor-set /does/not/exist", 1, "no such file"},
		{"help", 0, "Usage"},
		{"inspect -h", 0, "-descriptor-set"},
		{"version", 0, "protonats v-test"},
	} {
		code, out, errOut := protonatsCLI(t, strings.Fields(c.args)...)
		if code != c.code || !strings.Contains(out+errOut, c.want) {
			t.Errorf("%q: %d %s%s", c.args, code, out, errOut)
		}
	}
}

func TestCLITopology(t *testing.T) {
	srv := startServer(t)
	js := newJS(t, connect(t, srv))
	orders := descriptors(t, nil, "orders/v1/events.proto")
	billing := descriptors(t, nil, "billing/v1/service.proto")
	run := func(want int, args ...string) string {
		t.Helper()
		code, out, errOut := protonatsCLI(t, append(args, "--server", srv.ClientURL())...)
		if code != want {
			t.Errorf("%v: status %d, want %d: %s%s", args, code, want, out, errOut)
		}
		return out + errOut
	}
	if s := run(1, "topology", "apply", "--descriptor-set", billing); !strings.Contains(s, "missing external stream ORDERS") {
		t.Errorf("an external stream is missing: %s", s)
	}
	run(3, "topology", "diff", "--descriptor-set", orders)
	if _, err := js.Stream(testCtx(t), "ORDERS"); err == nil {
		t.Fatal("diff created a stream")
	}
	run(0, "topology", "apply", "--descriptor-set", orders)
	run(0, "topology", "apply", "--descriptor-set", billing)
	if s := run(0, "topology", "diff", "--descriptor-set", billing); s != "no differences\n" {
		t.Errorf("after apply: %q", s)
	}
	// Somebody widens the stream; shrinking it back needs consent.
	s, err := js.Stream(testCtx(t), "ORDERS")
	must(t, err)
	c := s.CachedInfo().Config
	c.MaxAge *= 2
	_, err = js.UpdateStream(testCtx(t), c)
	must(t, err)
	if s := run(1, "topology", "apply", "--descriptor-set", orders); !strings.Contains(s, "older messages would be removed") {
		t.Error(s)
	}
	run(0, "topology", "apply", "--allow-unsafe", "ORDERS", "--descriptor-set", orders)
	run(0, "topology", "diff", "--descriptor-set", orders)

	code, _, errOut := protonatsCLI(t, "topology", "diff", "--descriptor-set", orders, "--server", "nats://user:hunter2@127.0.0.1:1")
	if code != 1 || strings.Contains(errOut, "hunter2") {
		t.Error(code, errOut)
	}
}

// init and the commands that run Buf. task test puts buf into PATH.
func TestCLIProject(t *testing.T) {
	if _, err := exec.LookPath("buf"); err != nil {
		if os.Getenv("CI") != "" {
			t.Fatal("buf is required in CI")
		}
		t.Skip("buf is not installed")
	}
	dir := t.TempDir()
	if code, _, errOut := protonatsCLI(t, "init", dir); code != 1 || !strings.Contains(errOut, "go mod init") {
		t.Errorf("init without a module: %d %s", code, errOut)
	}
	must(t, os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module example.com/x\n"), 0o600))
	if code, out, errOut := protonatsCLI(t, "init", dir); code != 0 {
		t.Fatal(code, out, errOut)
	}
	if code, out, errOut := protonatsCLI(t, "inspect", dir); code != 0 || out != "service greeter.v1.GreeterService\n  rpc      Greet: rpc.greeter.v1.GreeterService.Greet\n" {
		t.Error(code, out, errOut)
	}
	// The second run keeps edited files and refreshes the options.
	must(t, os.WriteFile(filepath.Join(dir, "protonats.yaml"), []byte("# mine\n"), 0o600))
	options := filepath.Join(dir, "third_party/protonats/v1/options.proto")
	must(t, os.WriteFile(options, []byte("// old\n"), 0o600))
	if code, _, errOut := protonatsCLI(t, "init", dir); code != 0 {
		t.Fatal(errOut)
	}
	mine, _ := os.ReadFile(filepath.Join(dir, "protonats.yaml"))
	fresh, _ := os.ReadFile(options)
	want, err := os.ReadFile("../proto/protonats/v1/options.proto")
	must(t, err)
	if string(mine) != "# mine\n" || !bytes.Equal(fresh, want) {
		t.Error("init must keep user files and refresh the options")
	}
	// The project it writes passes Buf's own checks.
	for _, args := range [][]string{{"lint"}, {"format", "--diff", "--exit-code", "proto"}} {
		cmd := exec.Command("buf", args...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Errorf("buf %v: %v\n%s", args, err, out)
		}
	}
}
