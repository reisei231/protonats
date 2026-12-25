// protoc-gen-protonats-asyncapi is a protoc and Buf plugin that describes
// Protonats contracts: asyncapi.yaml, topology.json and subjects.md.
//
// It writes one set of files per invocation. Buf runs a plugin once per
// directory by default, so set strategy: all in buf.gen.yaml.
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
		fmt.Println("protoc-gen-protonats-asyncapi", pnversion.Of(version))
		return
	}
	var params flag.FlagSet
	var o generator.DocsOptions
	params.StringVar(&o.Title, "title", "", "title of the AsyncAPI document")
	params.StringVar(&o.Version, "version", "", "version of the described API")
	protogen.Options{ParamFunc: params.Set}.Run(func(p *protogen.Plugin) error { return generator.GenerateDocs(p, o) })
}
