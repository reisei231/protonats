# Logging, metrics, tracing, validation and health

The RPC and event packages depend on none of these. Logging and health checks need only the standard library. The others are
modules of their own, so their dependencies reach only the projects that import them.

| Package | Purpose |
|---|---|
| `github.com/reisei231/protonats/middleware/logging` | `log/slog` |
| `github.com/reisei231/protonats/contrib/prometheus` | Prometheus metrics |
| `github.com/reisei231/protonats/contrib/otel` | OpenTelemetry traces |
| `github.com/reisei231/protonats/contrib/protovalidate` | `buf.validate` rules |
| `github.com/reisei231/protonats/health` | liveness and readiness over HTTP |

Every middleware package has the same methods. Install the ones you need:

```go
metrics, err := prometheus.New(nil) // the default registry; call once
if err != nil {
    return err
}
valid, err := protovalidate.New(nil)
if err != nil {
    return err
}
tracing, logs := otel.New(nil), logging.New(nil)

app, err := protonats.New(
    protonats.WithUnaryServerMiddleware(tracing.UnaryServer(), metrics.UnaryServer(), logs.UnaryServer(), valid.UnaryServer()),
    protonats.WithStreamServerMiddleware(tracing.StreamServer(), metrics.StreamServer(), logs.StreamServer(), valid.StreamServer()),
    protonats.WithConsumerMiddleware(tracing.Consumer(), metrics.Consumer(), logs.Consumer(), valid.Consumer()),
    protonats.WithUnaryClientMiddleware(tracing.UnaryClient(), metrics.UnaryClient()),
    protonats.WithStreamClientMiddleware(tracing.StreamClient(), metrics.StreamClient()),
)
publisher := ordersv1.NewOrderCreatedPublisher(js, jetstream.WithPublisherMiddleware(tracing.Publisher(), metrics.Publisher()))
```

## Logging

One record per call, stream, published event and delivery. Successes have the level Debug, errors Warn; `logging.WithLevels`
changes that. Records contain names, codes, durations, the request ID and the error text, never payloads or metadata.

## Prometheus

| Metric | Labels |
|---|---|
| `protonats_rpc_server_duration_seconds`, `protonats_rpc_client_duration_seconds` | `service`, `method`, `code` |
| `protonats_rpc_server_active` | `service`, `method` |
| `protonats_stream_server_total`, `protonats_stream_client_total` | `service`, `method`, `code` |
| `protonats_stream_server_messages_total`, `protonats_stream_client_messages_total` | `service`, `method` |
| `protonats_event_publish_duration_seconds` | `message`, `result` |
| `protonats_event_handle_duration_seconds` | `message`, `service`, `method`, `stream`, `durable`, `result` |

Label values come from contracts only. Subjects are not labels, because a subject template may contain IDs. Requests refused
before a handler starts, for example by `concurrency`, do not reach middleware and are not counted on the server.

## OpenTelemetry

Client, server, producer and consumer spans are joined through the `traceparent` header. The adapter uses the W3C format
regardless of the global propagator. Spans record the status code of an error, not its text.

## Protovalidate

Requests that violate a rule are refused with `InvalidArgument` and a `buf.validate.Violations` detail. The publisher
middleware refuses invalid events. An invalid JetStream event goes to the dead-letter stream at once; without a dead-letter
stream it is handled like a failed event. Messages sent on a stream and RPC responses are not validated.

## Health

```go
mux.Handle("/", health.Handler(app, health.WithCheck("database", db.PingContext)))
```

| Path | 200 when |
|---|---|
| `/livez` | the NATS connection is not closed for good. A connection that is being restored is fine |
| `/readyz` | the App is started and not stopping, NATS answers a round trip, the last pull of every JetStream consumer succeeded, and all extra checks pass |

Otherwise the status is 503. The body names the checks without error texts; `health.WithErrorHandler` receives those. A
deleted consumer is noticed with the next pull. `App.Live` and `App.Ready` give the same answers without HTTP.
