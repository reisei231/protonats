# Delivery guarantees

| | Core events | JetStream events | RPC |
|---|---|---|---|
| Guarantee | at most once | at least once after a successful `Publish` | none; the caller sees a result or an error |
| Nobody listens | lost | stored | `Unavailable` |
| Handler error | reported to the error handler | redelivered, terminated or dead-lettered | returned to the caller |

Nothing here is exactly-once for business operations. Make handlers idempotent, for example with a unique key in your
database.

## Publishing

`Publish` on a JetStream publisher returns nil only after the stream has confirmed the event. After a timeout the event may
or may not be stored. Repeat it with the same `jetstream.WithMessageID`: the stream drops duplicates within its
`duplicate_window` (2 minutes by default on the server). By default each `Publish` call has a random ID.

## Automatic acknowledgement

| Handler result | Action |
|---|---|
| `nil` | Ack |
| any error, or a panic | redelivery after the `redelivery` delay for this delivery number |
| `protonats.RetryAfter(d)` | redelivery after `d` |
| `protonats.Reject(err)` | terminated; `err` goes to the error handler |
| `protonats.DeadLetter(err)` | moved to the dead-letter stream now |

After `max_processing_attempts` deliveries the message is given up: dead-lettered, or terminated when there is no
dead-letter stream. The broker's delivery number is the count, so deliveries interrupted by a crash count too. An event that
cannot be decoded is given up at once. Without `dead_letter` in the contract, `DeadLetter` is an ordinary error.

Which delay applies:

1. `RetryAfter(d)`, if the handler returned it.
2. `redelivery`, for all other errors.
3. `backoff`, or `ack_wait` without it, only when the message was not settled at all, for example after a crash. The server
   replaces `ack_wait` with `backoff`, so setting both is an error.

The handler context ends after 90% of `ack_wait`, because afterwards the message goes to another worker. For longer work,
set `in_progress_interval`: a heartbeat then extends `ack_wait` until the handler returns, and the context has no deadline.

## Manual acknowledgement

With `ack_mode: ACK_MODE_MANUAL` the handler receives a `*jetstream.Message` with `Ack`, `Nak`, `NakWithDelay`, `Term` and
`InProgress`. The first decision wins, later ones return `ErrSettled`. A handler that returns without a decision is reported
with `ErrNotSettled` and the message comes back after `ack_wait`. The returned error is only reported. A dead-letter stream
then receives messages above `max_processing_attempts` and undecodable events.

## Dead letters

`dead_letter` requires `max_deliver: -1` (the default) and a positive `max_processing_attempts`. With a finite
`max_deliver` the broker could stop delivering while the dead-letter stream is unavailable, and the message would be stuck.
The server-side setting is checked again at startup. A target that leads back to the same consumer is refused.

The transfer has four steps:

1. save the decision (reason, error, deliveries, time) in a key-value bucket;
2. publish the original payload to the dead-letter stream and wait for its confirmation;
3. acknowledge the original and wait for the server's confirmation;
4. delete the decision.

| Failure | Result |
|---|---|
| dead-letter stream unavailable | the message comes back with a growing delay, up to `redelivery.max_delay`; only the transfer is repeated, the handler does not run, the original reason is kept |
| crash after 1 | the next delivery finds the decision and continues with 2 |
| crash after 2, or the ack is lost | the copy is published again with the same message ID. The dead-letter stream drops it within its `duplicate_window`; later, a second copy is stored. Consumers of dead letters should compare `Protonats-Dlq-Stream`, `-Durable` and `-Sequence` |
| bucket unavailable in 1 | the transfer continues. If publishing fails as well, an early `DeadLetter` is lost: below the attempt limit the handler runs again; above it the transfer is repeated with a generic reason |
| bucket unavailable on redelivery | redelivered messages wait, because it is unknown whether they were given up. First deliveries are not affected |
| crash between 3 and 4 | the entry is left over until the TTL |

The bucket is `PROTONATS_DLQ` with a TTL of 7 days and one replica. If the dead-letter stream is down longer than that, the
decision is lost as described above. In a cluster use more replicas:

```go
bucket := jetstream.DefaultDecisionBucket()
bucket.Replicas = 3
app, err := protonats.New(protonats.WithJetStreamOptions(jetstream.WithDecisionBucket(bucket)))
```

`WithDecisionStore` replaces the bucket with your own store. In Validate and Manual mode the bucket has to exist.

A dead letter keeps the payload, the message type and the request, correlation and trace identifiers. Metadata and custom
headers are **not** copied, because they may hold tokens. The error text is stored, up to 1 KiB; remove sensitive data with
`WithDeadLetterReason`.

The source stream's limits still apply. A message that `max_age`, `max_msgs` or `max_bytes` removes before it was processed or
transferred is gone.

## Stopping

`Stop` cancels waiting pulls. A message that the server sent at that very moment is not lost, but comes back after
`ack_wait` and has used one delivery.
