// protonats is a command line tool for projects that use Protonats. It is a
// convenience: buf generate and the runtime work without it.
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/reisei231/protonats/internal/cli"
	pnversion "github.com/reisei231/protonats/internal/version"
)

// version is set by the release build.
var version = ""

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := cli.Run(ctx, cli.Env{Stdout: os.Stdout, Stderr: os.Stderr, Environ: os.Environ(), Version: pnversion.Of(version)}, os.Args[1:])
	stop()
	os.Exit(code)
}
