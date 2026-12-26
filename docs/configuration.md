# Configuration

## Priority

From the lowest to the highest:

1. library defaults
2. protobuf options
3. YAML (`WithConfig`), later files over earlier ones
4. environment (`WithEnv`)
5. Go options (`WithOverrides` and the other `With...` options)
6. per-call options, for call parameters only

The source is compared first. Within one source, a method or consumer overrides its service. A service timeout in YAML
therefore overrides a method timeout in protobuf. A list replaces the lower list as a whole; an empty list clears it.

YAML and ENV are read only when they are enabled. Unknown keys, unknown service or method names and malformed values are
errors before any subscription is opened. A configuration may name only services that the process registers or, through
`App.RPCClient`, calls.

## Keys

```yaml
protonats:
  url: nats://localhost:4222
  shutdown_timeout: 30s
  topology:
    mode: auto                # auto, validate, manual
  server:
    concurrency: 100          # all RPC handlers of the process
    queue_size: 100
    max_timeout: 30s          # cap for the budget requested by clients
    max_streams: 1000         # open server streams
  services:
    billing.v1.BillingService:
      queue_group: billing    # RPC and Core consumers
      concurrency: 50         # unary RPC
      timeout: 5s             # unary RPC
      methods:
        GetInvoice:
          queue_group: billing
          timeout: 3s
          max_attempts: 2
          initial_backoff: 100ms
          max_backoff: 2s
          attempt_timeout: 1s
        WatchInvoices:        # server streaming
          stream_window: 64
          idle_timeout: 15s
      consumers:
        ProcessOrder:
          concurrency: 20
          # JetStream, broker side:
          ack_wait: 60s
          max_deliver: -1
          max_ack_pending: 100
          # backoff: [1s, 5s]  # instead of ack_wait
          # JetStream, worker side:
          batch_size: 50
          pull_timeout: 5s
          max_processing_attempts: 5
          in_progress_interval: 10s
          redelivery_initial_delay: 1s
          redelivery_max_delay: 1m
```

Durations need a unit. `max_attempts`, the backoffs and `attempt_timeout` matter to clients; `timeout` matters to both
sides.

`protonats validate --config FILE --env` checks a configuration without starting the application.

Without an explicit `max_timeout`, the cap is 30s, or the method timeout when that is longer.

## Environment names

Take the path below `protonats`, write every element in upper case, replace everything except letters and digits with `_`,
join the elements with `__` and add the prefix `PROTONATS_`:

```
server.concurrency
  → PROTONATS_SERVER__CONCURRENCY
services."billing.v1.BillingService".consumers.ProcessOrder.concurrency
  → PROTONATS_SERVICES__BILLING_V1_BILLINGSERVICE__CONSUMERS__PROCESSORDER__CONCURRENCY
```

Lists are separated by commas. When two registered names give the same variable, startup fails. Every variable with the
prefix must be known, so do not use the prefix for anything else.

## Secrets

Do not put secrets in `.proto` files. `url` may contain credentials; it is not logged and is removed from connection errors.
`WithNATSOptions(nats.UserCredentials(...))` is the better place.
