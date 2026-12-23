// protoc-gen-go-protonats is a protoc and Buf plugin that generates typed NATS
// clients, servers, publishers, consumers and topology.
package main

import (
	"flag"
	"fmt"
	"runtime/debug"

	"google.golang.org/protobuf/compiler/protogen"

	"github.com/reisei231/protonats/internal/generator"
)

// version is set by the release build.
var version = ""

func main() {
	show := flag.Bool("version", false, "print the version and exit")
	flag.Parse()
	if *show {
		if version == "" {
			version = "devel"
			if bi, ok := debug.ReadBuildInfo(); ok && bi.Main.Version != "" {
				version = bi.Main.Version
			}
		}
		fmt.Println("protoc-gen-go-protonats", version)
		return
	}
	protogen.Options{}.Run(generator.Generate)
}
