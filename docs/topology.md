# Topology

Generated code declares resources as data. `billingv1.ServiceTopology()` returns the plan of `billing/v1/service.proto` and
`app.Plan()` the plan of an application with all configuration applied. Neither uses the network.

## Ownership

- **Streams** are managed only after `Register<File>Topology(app)`. Importing a contract never makes you the owner of its
  streams.
- **Consumers** registered in an application are managed by it.
- **Everything else** a consumer refers to is external: it is checked, never created or changed.

## Modes

| Mode | Behavior |
|---|---|
| `Manual` (default) | uses existing resources; startup fails when a consumer does not exist |
| `Validate` | compares and returns a `*topology.Error` with the `Diff`; changes nothing |
| `Auto` | creates missing managed resources and applies safe changes |

Auto never deletes or recreates anything. It checks the whole plan first and changes nothing when the plan contains a missing
external stream or an unsafe change. Several replicas may start at once, and a repeated run finds no differences.

## What is compared

Only declared settings. A setting that is absent in the contract gets the default when the resource is created and is left
alone afterwards; so are settings that Protonats does not know, such as placement or compression. Removing a setting from the
contract therefore does not reset it on the server.

| Change | Auto |
|---|---|
| more subjects, larger or removed limits, more replicas, description | applied |
| `ack_wait`, `backoff`, `max_ack_pending`, larger `max_deliver` | applied |
| fewer subjects, smaller limits, fewer replicas, retention, discard, shorter duplicate window | needs consent |
| consumer filters, smaller `max_deliver` | needs consent |
| storage, `deliver_policy`, ack policy | refused; the server cannot change them |

Consent is given per resource: `protonats.WithUnsafeTopologyChanges("ORDERS", "ORDERS/billing-orders")`, or
`topology.AllowUnsafe` for `topology.Reconcile`.

When versions of an application with different declarations run at the same time, each applies its own at startup. The last
one wins.

## Without App

`protonats topology show`, `diff` and `apply` do the same from the [command line](tools.md).

```go
diff, err := topology.Reconcile(ctx, js, ordersv1.EventsTopology(), topology.Auto)
```

`(*jetstream.Subscriber).Plan` returns the resources of registered consumers for the same purpose. The generated
`<Stream>StreamConfig()` and `<Service>_<Method>_ConsumerConfig()` return plain nats.go configurations for other tools.
