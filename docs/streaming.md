# Server streaming

A method that returns `stream` sends any number of messages for one request, over NATS Core:

```proto
rpc Watch(WatchRequest) returns (stream Change);
```

```go
func (s *service) Watch(ctx context.Context, req *WatchRequest, out *rpc.ServerStream[*Change]) error {
    for {
        select {
        case c := <-s.changes:
            if err := out.Send(c); err != nil {
                return err // the client is gone
            }
        case <-out.Draining():
            return nil // the server is shutting down
        case <-ctx.Done():
            return ctx.Err()
        }
    }
}
```

```go
stream, err := client.Watch(ctx, &WatchRequest{}) // returns when the server has accepted the call
if err != nil {
    return err
}
for change, err := range stream.All() { // closes the stream when the loop ends
    if err != nil {
        return err
    }
    // ...
}
```

`Recv` returns `io.EOF` after a successful end. Without `All`, read until an error or call `Close`.

## Guarantees

- Messages arrive in order and without gaps. A lost message ends the stream with `DataLoss`; it is never skipped silently.
- A successful end means that the client has got every message. A nil error from `Send` does not mean that: the message may
  still be on its way.
- A stream lives in one server process and one client process. It does not survive a restart of either side and is never
  resumed or retried. Put a position into your request if clients should continue where they stopped, or use a JetStream
  consumer when events must not be lost.

## Flow control

The client accepts `stream_window` messages (64 by default) that `Recv` has not returned yet. When they are used up, `Send`
blocks until the client catches up. This bounds the client's memory to window × message size. A larger window helps with small
messages over slow links. Keep window × message size below the pending limit of the NATS subscription (64 MiB by default in
nats.go); above it messages are dropped and the stream ends with `DataLoss`.

## Ending

| Event | Client sees | Handler sees |
|---|---|---|
| handler returns nil | `io.EOF` after the last message | – |
| handler returns an error or panics | the status, after the messages sent before it | – |
| `Close`, loop left, context canceled | `Canceled` | context canceled, `Send` returns `Canceled` |
| `timeout` of the method or client deadline | `DeadlineExceeded` | context deadline |
| client or its connection is lost | `Unavailable`, if it still runs | context canceled after `idle_timeout` |
| server or its connection is lost | `Unavailable` after `idle_timeout` | – |
| graceful stop | what the handler returns | `Draining()` is closed; the context is canceled when the stop times out |

Both sides send something at least every third of `idle_timeout` (15s by default, 300ms to 10m), so a stream without messages
stays open.

## Settings

| Setting | Where | Default |
|---|---|---|
| `stream_window`, `idle_timeout` | method options, YAML, ENV, `rpc.WithStreamWindow`, `rpc.WithIdleTimeout` | 64, 15s |
| `timeout` | method only; limits the whole stream | none |
| `max_streams` | `protonats.server`, `rpc.WithMaxStreams` | 1000 per server |

A service-wide `timeout` applies to unary methods only. Open streams do not count towards `concurrency`; above `max_streams` a
call is refused with `ResourceExhausted`.

## NATS permissions

A stream needs more than a unary call:

- the client publishes acknowledgements to an inbox of the server, so it needs publish permission for that inbox prefix;
- the server sends many messages for one request, so `allow_responses` needs a sufficient `max` and `expires`, or the server
  needs publish permission for the clients' inboxes.

With `nats.CustomInboxPrefix` on the server connection the permission can be limited to that prefix.
