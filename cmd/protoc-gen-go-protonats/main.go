// protoc-gen-go-protonats is a protoc and Buf plugin that generates typed NATS
// clients, servers, publishers, consumers and topology.
package main

import (
	"flag"
	"fmt"

	"google.golang.org/protobuf/compiler/protogen"

	"github.com/reisei231/protonats/internal/generator"
	pnversion "github.com/reisei231/protonats/internal/version"
)

// version is set by the release build.
var version = ""

func main() {
	show := flag.Bool("version", false, "print the version and exit")
	flag.Parse()
	if *show {
		fmt.Println("protoc-gen-go-protonats", pnversion.Of(version))
		return
	}
	protogen.Options{}.Run(generator.Generate)
}
