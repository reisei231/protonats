module github.com/reisei231/protonats/integration

go 1.27.0

replace (
	github.com/reisei231/protonats => ..
	github.com/reisei231/protonats/examples/billing => ../examples/billing
	github.com/reisei231/protonats/examples/orders => ../examples/orders
	github.com/reisei231/protonats/examples/quickstart => ../examples/quickstart
)

require (
	github.com/bufbuild/protocompile v0.14.1
	github.com/nats-io/nats-server/v2 v2.15.4
	github.com/nats-io/nats.go v1.56.0
	github.com/reisei231/protonats v0.0.0-00010101000000-000000000000
	github.com/reisei231/protonats/examples/billing v0.0.0-00010101000000-000000000000
	github.com/reisei231/protonats/examples/orders v0.0.0-00010101000000-000000000000
	github.com/reisei231/protonats/examples/quickstart v0.0.0-00010101000000-000000000000
	google.golang.org/grpc v1.86.0
	google.golang.org/protobuf v1.36.12
)

require (
	github.com/antithesishq/antithesis-sdk-go v0.9.0-default-no-op // indirect
	github.com/google/go-tpm v0.9.8 // indirect
	github.com/klauspost/compress v1.21.0 // indirect
	github.com/minio/highwayhash v1.0.4 // indirect
	github.com/nats-io/jwt/v2 v2.9.1 // indirect
	github.com/nats-io/nkeys v0.5.1 // indirect
	github.com/nats-io/nuid v1.0.1 // indirect
	go.yaml.in/yaml/v3 v3.0.6 // indirect
	golang.org/x/crypto v0.61.0 // indirect
	golang.org/x/net v0.64.0 // indirect
	golang.org/x/sync v0.25.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/text v0.45.0 // indirect
	golang.org/x/time v0.16.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260921155816-b14227669459 // indirect
)
