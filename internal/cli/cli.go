// Package cli implements the protonats command. It reads contracts with Buf and
// uses the same model, topology and configuration code as the plugins and the
// runtime.
package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/reisei231/protonats/config"
	"github.com/reisei231/protonats/internal/generator"
	"github.com/reisei231/protonats/internal/natsutil"
	"github.com/reisei231/protonats/topology"
)

// Env is what the command uses of its process.
type Env struct {
	Stdout, Stderr io.Writer
	Environ        []string
	Version        string
}

func (e Env) lookup(key string) string {
	for _, kv := range e.Environ {
		if v, ok := strings.CutPrefix(kv, key+"="); ok {
			return v
		}
	}
	return ""
}

const usage = `Usage: protonats <command> [flags] [input]

Commands that need no NATS server:
  init              create the files of a new project, or refresh the copied options
  generate          run buf generate
  validate          check contracts and, with --config and --env, configuration
  inspect           print services, events, consumers and topology
  topology show     print the declared streams and consumers
  version           print the version

Commands that connect to a NATS server:
  topology diff     compare the server with the declaration, change nothing
  topology apply    create what is missing and apply safe changes

input is anything buf build accepts, by default the current directory.
Run protonats <command> -h for the flags.

Exit status: 0 on success, 1 on an error, 2 on wrong usage, 3 when topology diff
finds differences.
`

// errUsage marks errors in the command line.
var errUsage = errors.New("wrong usage")

// errDiffers makes topology diff exit with status 3.
var errDiffers = errors.New("the server differs from the declaration")

// Run executes one command and returns the exit status.
func Run(ctx context.Context, env Env, args []string) int {
	err := run(ctx, env, args)
	switch {
	case err == nil, errors.Is(err, flag.ErrHelp):
		return 0
	case errors.Is(err, errDiffers):
		return 3
	case errors.Is(err, errUsage):
		fmt.Fprintf(env.Stderr, "protonats: %v\n", err)
		return 2
	}
	fmt.Fprintf(env.Stderr, "protonats: %v\n", err)
	return 1
}

func run(ctx context.Context, env Env, args []string) error {
	if len(args) == 0 {
		fmt.Fprint(env.Stderr, usage)
		return fmt.Errorf("%w: a command is required", errUsage)
	}
	cmd, args := args[0], args[1:]
	switch cmd {
	case "init":
		return runInit(env, args)
	case "generate":
		return runGenerate(ctx, env, args)
	case "validate":
		return runValidate(ctx, env, args)
	case "inspect":
		return runInspect(ctx, env, args)
	case "topology":
		return runTopology(ctx, env, args)
	case "version", "--version", "-version":
		fmt.Fprintln(env.Stdout, "protonats", env.Version)
		return nil
	case "help", "-h", "--help", "-help":
		fmt.Fprint(env.Stdout, usage)
		return nil
	}
	fmt.Fprint(env.Stderr, usage)
	return fmt.Errorf("%w: unknown command %q", errUsage, cmd)
}

type list []string

func (l *list) String() string     { return strings.Join(*l, ",") }
func (l *list) Set(s string) error { *l = append(*l, s); return nil }

// source holds the flags that select contracts and configuration.
type source struct {
	set     *flag.FlagSet
	descs   string
	paths   list
	configs list
	env     bool
}

func newSource(env Env, name string, withConfig bool) *source {
	s := &source{set: flag.NewFlagSet("protonats "+name, flag.ContinueOnError)}
	s.set.SetOutput(env.Stderr)
	s.set.StringVar(&s.descs, "descriptor-set", "", "read a binary FileDescriptorSet or Buf image, made with imports and source info, instead of running buf")
	s.set.Var(&s.paths, "path", "limit the input to this file or directory; repeatable")
	if withConfig {
		s.set.Var(&s.configs, "config", "apply this YAML configuration; repeatable")
		s.set.BoolVar(&s.env, "env", false, "apply PROTONATS_* environment variables")
	}
	return s
}

func parse(set *flag.FlagSet, args []string) error {
	if err := set.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return err
		}
		return fmt.Errorf("%w: %w", errUsage, err)
	}
	return nil
}

func (s *source) load(ctx context.Context, env Env, args []string) (*generator.Contract, *config.Resolver, error) {
	if err := parse(s.set, args); err != nil {
		return nil, nil, err
	}
	if s.set.NArg() > 1 || s.descs != "" && (s.set.NArg() > 0 || len(s.paths) > 0) {
		return nil, nil, fmt.Errorf("%w: expected one input; flags come before it", errUsage)
	}
	r := config.NewResolver()
	for _, path := range s.configs {
		c, err := config.Load(path)
		if err != nil {
			return nil, nil, err
		}
		r.AddFile(c)
	}
	if s.env {
		r.AddEnv(env.Environ)
	}
	input := "."
	if s.set.NArg() == 1 {
		input = s.set.Arg(0)
	}
	c, err := load(ctx, env, s.descs, input, s.paths)
	return c, r, err
}

func runGenerate(ctx context.Context, env Env, args []string) error {
	cmd := exec.CommandContext(ctx, "buf", append([]string{"generate"}, args...)...)
	cmd.Stdout, cmd.Stderr, cmd.Env = env.Stdout, env.Stderr, env.Environ
	return bufError("buf generate", cmd.Run())
}

func runValidate(ctx context.Context, env Env, args []string) error {
	s := newSource(env, "validate", true)
	c, r, err := s.load(ctx, env, args)
	if err != nil {
		return err
	}
	if err := c.CheckConfig(r); err != nil {
		return err
	}
	fmt.Fprintln(env.Stdout, "ok")
	return nil
}

func format(set *flag.FlagSet) *string {
	return set.String("format", "text", "output format: text or json")
}

func checkFormat(f string) error {
	if f != "text" && f != "json" {
		return fmt.Errorf("%w: unknown format %q", errUsage, f)
	}
	return nil
}

func runInspect(ctx context.Context, env Env, args []string) error {
	s := newSource(env, "inspect", false)
	f := format(s.set)
	c, _, err := s.load(ctx, env, args)
	if err != nil {
		return err
	}
	if err := checkFormat(*f); err != nil {
		return err
	}
	sum, err := c.Summary()
	if err != nil {
		return err
	}
	if *f == "json" {
		return generator.WriteJSON(env.Stdout, sum)
	}
	return sum.WriteText(env.Stdout)
}

func runTopology(ctx context.Context, env Env, args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("%w: expected topology show, diff or apply", errUsage)
	}
	sub, args := args[0], args[1:]
	if sub != "show" && sub != "diff" && sub != "apply" {
		return fmt.Errorf("%w: unknown command topology %q", errUsage, sub)
	}
	s := newSource(env, "topology "+sub, true)
	var (
		f             *string
		server, creds string
		timeout       time.Duration
		unsafe        list
	)
	if sub == "show" {
		f = format(s.set)
	} else {
		s.set.StringVar(&server, "server", "", "NATS server URL; by default protonats.url of the configuration, NATS_URL or "+nats.DefaultURL)
		s.set.StringVar(&creds, "creds", "", "NATS credentials file")
		s.set.DurationVar(&timeout, "timeout", 30*time.Second, "limit for the whole command")
	}
	if sub == "apply" {
		s.set.Var(&unsafe, "allow-unsafe", "permit changes that may lose messages to this STREAM or STREAM/durable; repeatable")
	}
	c, r, err := s.load(ctx, env, args)
	if err != nil {
		return err
	}
	if err := c.CheckConfig(r); err != nil {
		return err
	}
	plan, err := c.Plan(r)
	if err != nil {
		return err
	}
	if sub == "show" {
		if err := checkFormat(*f); err != nil {
			return err
		}
		if *f == "json" {
			return generator.WriteJSON(env.Stdout, generator.SummarizeTopology(plan))
		}
		_, err := fmt.Fprint(env.Stdout, plan)
		return err
	}

	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	js, done, err := connect(env, r, server, creds)
	if err != nil {
		return err
	}
	defer done()
	if sub == "diff" {
		diff, err := topology.Compare(ctx, js, plan)
		if err != nil {
			return err
		}
		if diff.Empty() {
			fmt.Fprintln(env.Stdout, "no differences")
			return nil
		}
		fmt.Fprint(env.Stdout, diff)
		return errDiffers
	}
	diff, err := topology.Reconcile(ctx, js, plan, topology.Auto, topology.AllowUnsafe(unsafe...))
	if err != nil {
		return err
	}
	if diff.Empty() {
		fmt.Fprintln(env.Stdout, "no differences")
		return nil
	}
	fmt.Fprintf(env.Stdout, "applied:\n%s", diff)
	return nil
}

func connect(env Env, r *config.Resolver, server, creds string) (jetstream.JetStream, func(), error) {
	if server == "" {
		g, err := r.Global()
		if err != nil {
			return nil, nil, err
		}
		server = config.Or(g.URL, "")
	}
	if server == "" {
		server = env.lookup("NATS_URL")
	}
	if server == "" {
		server = nats.DefaultURL
	}
	opts := []nats.Option{nats.Name("protonats"), nats.MaxReconnects(0)}
	if creds != "" {
		opts = append(opts, nats.UserCredentials(creds))
	}
	nc, err := nats.Connect(server, opts...)
	if err != nil { // the URL may contain a password
		return nil, nil, fmt.Errorf("connect to NATS: %w", errors.New(natsutil.Redact(err.Error(), server)))
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, nil, err
	}
	return js, nc.Close, nil
}
