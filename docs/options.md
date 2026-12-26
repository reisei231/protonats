# Options

The schema with comments on every field is [options.proto](../proto/protonats/v1/options.proto).

| Option | On | Purpose |
|---|---|---|
| `(protonats.v1.stream)` | file, repeated | declares a JetStream stream |
| `(protonats.v1.event)` | message | binds an event to a transport and a subject |
| `(protonats.v1.service)` | service | defaults, or `exclude: true` |
| `(protonats.v1.rpc)` | method | customizes an RPC, or `exclude: true` |
| `(protonats.v1.consumer)` | method | turns the method into an event consumer |

## Rules

- Every unary or server streaming method is an RPC unless it has the `consumer` option. Returning
  `google.protobuf.Empty` alone changes nothing. `rpc` and `consumer` are mutually exclusive, and a consumer must return
  `Empty`.
- Consumer settings are resolved in the order event, service, method. The service contributes only `queue_group`, and only
  to Core consumers, so it cannot redirect an imported event.
- Another transport than the event's needs a subject in the method.
- An absent field is not a zero: absent means "use the lower layer", `0` and `false` are values.
- A stream named by an event, a consumer or `dead_letter` has to be declared in the file or its imports. Use
  `external: true` for a stream that somebody else operates and that has no importable contract.
- Several consumers must not share a queue group on overlapping subjects, because each event would reach only one of them.
- JetStream settings on a Core consumer are errors, and vice versa.

## Defaults

| Setting | Default |
|---|---|
| RPC subject | `rpc.<package>.<Service>.<Method>` with the protobuf names |
| Queue group | `<package>.<Service>`; an empty value disables queueing |
| RPC timeout, attempts | 5s, 1 |
| Retry backoff | 100ms doubling up to 2s, with jitter |
| Stream window, idle timeout, timeout | 64, 15s, none |
| Core concurrency | 1 |
| JetStream concurrency, batch size, pull timeout | 10, 10, 5s |
| `ack_wait`, `max_deliver`, `max_ack_pending` | 30s, -1 (unlimited), 1000 |
| `max_processing_attempts` | unlimited; required with `dead_letter` |
| Redelivery delay after an error | 1s doubling up to 1m |
| New stream | limits retention, file storage, 1 replica, no limits, discard old |

Retries need both `idempotent: true` and `retry.max_attempts` above 1. `idempotent` is a promise by the author; nothing is
deduplicated.

## Subject templates

The subject of an event can refer to fields of the message:

```proto
option (protonats.v1.event) = {
  transport: JETSTREAM
  stream: "ORDERS"
  subject: "orders.{tenant_id}.{customer.id}.created"
};
```

- A reference takes a whole token. The field is a singular string, integer, bool or enum, possibly inside other messages.
- Publishing fails before anything is sent when a value is empty, absent, an unknown enum number, or contains `.`, `*`, `>`,
  whitespace or control characters, or when the subject is longer than 1024 bytes. Values are never escaped or replaced.
- Consumers subscribe to `orders.*.*.created` unless they declare subjects of their own, which are plain NATS subjects.
- Generated code has the constants `<Message>Subject` (the template) and `<Message>SubjectPattern` (for subscriptions). Do not put secrets or personal data into subjects:
  they appear in server logs, monitoring and permissions.

## Mixed contracts

Methods with a client stream are errors. Leave gRPC-only parts out explicitly:

```proto
rpc Chat(stream ChatRequest) returns (stream ChatResponse) {
  option (protonats.v1.rpc) = {exclude: true};
}
```

## Extension numbers

The extensions use 50931–50935 from the range that Protobuf leaves for in-house use (50000–99999). Another set of options
with the same numbers cannot be loaded into the same program. Before v1.0 the numbers should be registered in the
[global registry](https://github.com/protocolbuffers/protobuf/blob/main/docs/options.md). Changing them breaks compiled
descriptors, but not `.proto` sources.
