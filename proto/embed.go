// Package proto embeds the Protonats schemas, so that tools can copy them into
// projects that do not use the Buf Schema Registry.
package proto

import "embed"

// FS holds the .proto files below protonats/v1.
//
//go:embed protonats/v1/*.proto
var FS embed.FS
