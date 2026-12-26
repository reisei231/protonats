# Go API

## Two levels

**App** (`protonats.New`) opens a connection, checks the configuration, applies the topology, runs everything registered
and stops it. **Standalone components** do one job on a connection you already have:

| Component | Purpose | Generated functions that use it |
|---|---|---|
| `rpc.Client` | unary and streaming calls | `New<Service>NATSClient` |
| `rpc.Server` | serves RPC | `Register<Service>NATSServer` |
| `pubsub.Subscriber` | Core consumers | `Register<Message>Handler`, `Register<Service>Consumers` |
| `jetstream.Subscriber` | durable consumers | `Register<Message>Handler`, `Register<Message>ManualHandler`, `Register<Service>Consumers` |
| `topology.Reconcile` | streams and consumers | `<File>Topology` |

Registration functions accept small interfaces (`rpc.Registrar`, `pubsub.Registrar`, `jetstream.Registrar`,
`topology.Registrar`). `App` implements all of them. For a service with both Core and JetStream consumers, the generated
`<Service>ConsumerRegistrar` combines two of them.

## Generated files

| File | Contents |
|---|---|
| `*_protonats.pb.go` | RPC clients, server interfaces, subjects, descriptors |
| `*_protonats_publisher.pb.go` | publishers and event subjects |
| `*_protonats_consumer.pb.go` | consumer interfaces, registration, descriptors |
| `*_protonats_topology.pb.go` | stream and consumer declarations, plans |

A file is generated only when it has contents. The names do not collide with `protoc-gen-go-grpc`, so one service can
have both.

## Lifecycle

- Register everything before `Start`. Registration afterwards panics.
- `Start(ctx)` returns when subscriptions are active. `ctx` limits only the startup. After an error nothing is running.
- `Stop(ctx)` stops accepting work, closes `Draining()` of open streams and waits for running handlers. When `ctx` ends
  first, handler contexts are canceled, unfinished JetStream messages stay unacknowledged and `ctx.Err()` is returned.
  It can be called repeatedly.
- `App.Run(ctx)` combines both. It blocks until `ctx` is canceled or the connection is closed for good, then stops within
  the shutdown timeout (30s by default). A clean stop returns nil.

```go
server := rpc.NewServer(nc, rpc.WithConcurrency(100))
billingv1.RegisterBillingServiceNATSServer(server, handler)
if err := server.Start(ctx); err != nil {
    return err
}
<-ctx.Done()
stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
defer cancel()
return server.Stop(stopCtx)
```

## Connections

`App` closes only a connection it opened. With `protonats.WithConn` and in all standalone components the connection stays
yours. An App-owned connection reconnects without a limit; pass `protonats.WithNATSOptions` for credentials and TLS. After
a reconnect nats.go restores the subscriptions, and pull consumers continue.

## Load limits

- `rpc.Server` runs at most `concurrency` handlers and lets at most `queue_size` requests wait. Everything above is
  answered with `ResourceExhausted` at once. A service can have a lower limit of its own.
- Open server streams are limited by `max_streams`, not by `concurrency`.
- A Core subscription runs `concurrency` handlers, 1 by default to keep the order. More events wait in the client's
  pending buffer; when that is full, NATS drops events and reports a slow consumer.
- A JetStream worker never pulls more messages than it has free handlers.

## Three ways to use events

1. **A message with the `event` option** gives a publisher and `Register<Message>Handler`, without any service.
2. **A consumer method with its own subject** works with any message. If the message has no `event` option, the method also
   gets a publisher, `New<Service>_<Method>_Publisher`.
3. **A consumer method whose input is an event** inherits transport, stream and subject, also from another Go module.
