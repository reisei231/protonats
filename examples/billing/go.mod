module github.com/reisei231/protonats/examples/billing

go 1.26.0

replace (
	github.com/reisei231/protonats => ../..
	github.com/reisei231/protonats/examples/orders => ../orders
)

require (
	github.com/nats-io/nats.go v1.56.0
	github.com/reisei231/protonats v0.0.0-00010101000000-000000000000
	github.com/reisei231/protonats/examples/orders v0.0.0-00010101000000-000000000000
	google.golang.org/protobuf v1.36.12
)

require (
	github.com/klauspost/compress v1.20.0 // indirect
	github.com/nats-io/nkeys v0.4.16 // indirect
	github.com/nats-io/nuid v1.0.1 // indirect
	go.yaml.in/yaml/v3 v3.0.6 // indirect
	golang.org/x/crypto v0.57.0 // indirect
	golang.org/x/sys v0.48.0 // indirect
)
