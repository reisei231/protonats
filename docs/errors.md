# Errors

RPC errors are `*status.Error` values with a code, a message and optional protobuf details. Codes have the names and numbers
of gRPC codes; the package does not depend on gRPC.

```go
return nil, status.Errorf(status.NotFound, "no invoice %q", id)
return nil, status.Wrap(status.Unavailable, err, "database is down") // err stays in the server process
```

```go
var se *status.Error
switch {
case errors.Is(err, status.ErrNotFound):
case errors.As(err, &se):
    for _, d := range se.Details() {
        msg, err := d.UnmarshalNew()
        // ...
    }
}
```

## What a client can see

Only the code, the message and the details. Any other error or a panic becomes `Internal` with the message "internal error";
the original goes to the server's error handler.

| Situation | Code |
|---|---|
| no server is listening, or the connection is down | `Unavailable` (`errors.Is(err, nats.ErrNoResponders)` also works) |
| server overloaded, message above `max_payload` | `ResourceExhausted` |
| no response in time | `DeadlineExceeded` |
| the caller canceled | `Canceled` |
| damaged or foreign response, lost stream messages | `DataLoss` |
| nothing heard from the other side of a stream | `Unavailable` |
| request cannot be decoded, bad headers | `InvalidArgument` |
| request of an unknown protocol version | `Unimplemented` |

## Deadlines and cancellation

The method timeout and the caller's context both apply; the earlier one wins. The remaining budget is sent with every
attempt and the server limits it with `max_timeout`. Cancellation of a unary call is local: the server is not told, and
its handler may finish the work. Do not take `Canceled` or `DeadlineExceeded` as proof that nothing happened. Canceling
a [stream](streaming.md) does cancel its handler.

## Retries

Only methods with `idempotent: true` (or calls with `rpc.WithIdempotent()`) are retried, after `Unavailable`,
`ResourceExhausted` or an expired `attempt_timeout`. Streams are never retried. All attempts share the request ID and
the deadline. Without `attempt_timeout`, a lost reply uses up the whole deadline.

## Error handler

`WithErrorHandler` receives errors that have no caller: failed event handlers, internal RPC errors, connection trouble. They
are `*middleware.HandlerError` values where a handler is involved; recovered panics contain a `*middleware.PanicError` with
the stack. The default writes the text to `slog.Default()`, without payloads.
