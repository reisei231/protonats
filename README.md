# Protonats

Typed NATS services for Go, generated from Protobuf. One `buf generate` gives you:

- unary RPC clients and servers over NATS request/reply;
- publishers and subscriptions for NATS Core events;
- publishers and durable pull consumers for JetStream, with retries and a dead-letter stream;
- the declaration of streams and consumers, which the application can create, verify or leave alone.

Your code contains the business logic. There is no `Marshal`, `Subscribe` or `ConsumerConfig` to write.

> **Status:** v0.1 is under development and has not been released. The API and the wire format may still change.

## Requirements

- Go 1.26 or newer
- NATS Server with JetStream for events. Tests run against 2.15.4. Consumers with several filter subjects need at least 2.10.
- Buf or protoc

## Quick start

Start NATS from a checkout of this repository:

```sh
docker compose up -d      # or: nats-server -js
```

### 1. Describe a service

An ordinary proto3 service works without any Protonats options.

```proto
syntax = "proto3";
package users.v1;
option go_package = "example.com/demo/gen/users/v1;usersv1";

message GetUserRequest { string id = 1; }
message User { string id = 1; }

service UserService {
  rpc GetUser(GetUserRequest) returns (User);
}
```

### 2. Generate

```sh
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
go install github.com/reisei231/protonats/cmd/protoc-gen-go-protonats@latest
```

Until the first release, run `go install ./cmd/protoc-gen-go-protonats` in a checkout instead, and add
`replace github.com/reisei231/protonats => /path/to/checkout` to your `go.mod`.

```yaml
# buf.gen.yaml
version: v2
plugins:
  - local: protoc-gen-go
    out: gen
    opt: [paths=source_relative]
  - local: protoc-gen-go-protonats
    out: gen
    opt: [paths=source_relative]
```

```sh
buf generate
```

### 3. Serve and call

```go
app, err := protonats.New(protonats.WithURL(nats.DefaultURL))
if err != nil {
    return err
}
usersv1.RegisterUserServiceNATSServer(app, handler) // your implementation
return app.Run(ctx)                                 // blocks until ctx is canceled
```

```go
client := usersv1.NewUserServiceNATSClient(rpc.NewClient(nc)) // nc is your *nats.Conn
user, err := client.GetUser(ctx, &usersv1.GetUserRequest{Id: "42"})
if errors.Is(err, status.ErrNotFound) {
    // ...
}
```

Replicas of a server share the load. The runnable version is in [examples/quickstart](examples/quickstart):

```sh
cd examples/quickstart
go run ./server          # in one terminal
go run ./client 42       # in another one; prints "Ada"
```

### 4. Publish and consume events

Import `protonats/v1/options.proto` to describe events. Two independent modules show the whole path:
[examples/orders](examples/orders) owns the contract, [examples/billing](examples/billing) imports it.

```proto
message OrderCreated {
  option (protonats.v1.event) = {
    transport: JETSTREAM
    stream: "ORDERS"
    subject: "orders.events.created"
  };
  string order_id = 1;
}

service BillingService {
  rpc ProcessOrder(orders.v1.OrderCreated) returns (google.protobuf.Empty) {
    option (protonats.v1.consumer) = {durable: "billing-orders"};
  }
}
```

```go
ack, err := ordersv1.NewOrderCreatedPublisher(js).Publish(ctx, &ordersv1.OrderCreated{OrderId: "42"})
```

```go
app, err := protonats.New(
    protonats.WithURL(nats.DefaultURL),
    protonats.WithConfig("config.yaml"),
    protonats.WithEnv(),
    protonats.WithTopologyMode(topology.Auto), // create what this application owns
)
// ...
billingv1.RegisterServiceTopology(app) // billing owns the streams of billing/v1/service.proto
billingv1.RegisterBillingServiceNATSServer(app, h)
billingv1.RegisterBillingServiceConsumers(app, h)
return app.Run(ctx)
```

```sh
(cd examples/orders && go run ./cmd/publish 42)    # creates ORDERS and publishes
(cd examples/billing && go run ./cmd/billing)      # in another terminal: consumes and serves
(cd examples/billing && go run ./cmd/call 42)      # prints "invoice 42"
```

Settings change without regeneration:

```sh
PROTONATS_SERVICES__BILLING_V1_BILLINGSERVICE__CONSUMERS__PROCESSORDER__CONCURRENCY=3 go run ./cmd/billing
```

### Importing the options in your own project

The options are not in the Buf Schema Registry yet. Copy them from the Go module:

```sh
mkdir -p third_party
cp -R "$(go list -m -f '{{.Dir}}' github.com/reisei231/protonats)/proto/protonats" third_party/
chmod -R u+w third_party
```

```yaml
# buf.yaml
version: v2
modules:
  - path: proto
  - path: third_party
```

With protoc, add `-I third_party`. [testdata/standalone](testdata/standalone) is a complete project of this kind;
`task standalone` generates it with both tools. Contracts of another team are imported in the same way, and their Go
types come from their Go module, so nothing is generated twice.

## Features by version

| Version | Contents | State |
|---|---|---|
| v0.1 | Unary RPC, Core Pub/Sub, JetStream publish and pull consumers, options, topology (auto, validate, manual), YAML and ENV, middleware, retries, DLQ | implemented, not released |
| v0.2 | Subject templates, CLI, AsyncAPI, `topology.json`, OpenTelemetry, Prometheus, slog | planned |
| v1.0 | Server streaming, Protovalidate, health checks, stable API and protocol | planned |
| v1.1 | JWT, rate limiting, circuit breaker, idempotency stores | planned |
| later | Client and bidirectional streaming, outbox, inbox, service discovery | planned |

The generator reports an error with the file and the method when a contract asks for something unsupported.

## Limitations

- Delivery is at-least-once with JetStream and at-most-once with Core. Handlers have to tolerate duplicates.
- Canceling an RPC stops the waiting, not necessarily the remote handler.
- JetStream support covers streams, durable pull consumers and explicit acknowledgements. Push, ordered and ephemeral
  consumers, mirrors, sources and other stream settings are out of scope. Auto leaves unknown stream settings as they are.
- Conflicts between contracts are found within one plugin invocation. Buf runs a plugin once per directory by default;
  the runtime repeats the checks for everything registered in one application.
- YAML and ENV reach consumers declared as service methods. Handlers registered for a message type are configured in Go.
- The option extension numbers are not registered globally yet, see [docs/options.md](docs/options.md).

## Documentation

[Go API](docs/api.md) · [Options](docs/options.md) · [Configuration](docs/configuration.md) ·
[Delivery guarantees](docs/delivery.md) · [Topology](docs/topology.md) · [Errors](docs/errors.md) ·
[Middleware](docs/middleware.md) · [Wire protocol](docs/wire-protocol.md) · [Testing](docs/testing.md)

## License

[Apache-2.0](LICENSE)
