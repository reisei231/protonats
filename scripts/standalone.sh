#!/usr/bin/env bash
# Checks that an independent project can use the plugins with Buf and with plain
# protoc. Needs go, buf, protoc, protoc-gen-go and the Protonats plugins.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
app=$(mktemp -d)
trap 'rm -rf "$app"' EXIT

cp -R "$root/testdata/standalone/." "$app"
mkdir -p "$app/third_party" "$app/gen" "$app/gen-protoc" "$app/docs-protoc"
cp -R "$root/proto/protonats" "$app/third_party/"
cd "$app"

buf generate
mapfile -t files < <(cd proto && find . -name '*.proto' | sed 's|^\./||' | sort)
protoc -I proto -I third_party \
  --go_out=gen-protoc --go_opt=paths=source_relative \
  --go-protonats_out=gen-protoc --go-protonats_opt=paths=source_relative \
  --protonats-asyncapi_out=docs-protoc --protonats-asyncapi_opt=title=Demo \
  "${files[@]}"
# The headers of protoc-gen-go name the compiler version; the rest must match.
diff -r -I '^// 	protoc ' gen gen-protoc
diff -r docs docs-protoc
rm -rf gen-protoc docs-protoc

cat > go.mod <<EOF
module example.com/demo

go 1.26.0

replace github.com/reisei231/protonats => $root
EOF
go mod tidy >/dev/null 2>&1
go vet ./...
echo "standalone project: ok"
