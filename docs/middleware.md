# Middleware

| Type | Runs | Installed with |
|---|---|---|
| `middleware.UnaryServer` | around an RPC handler, after decoding | `WithUnaryServerMiddleware`, `rpc.WithServerMiddleware` |
| `middleware.UnaryClient` | once per call, around all attempts | `WithUnaryClientMiddleware`, `rpc.WithClientMiddleware` |
| `middleware.StreamServer` | around a streaming handler | `WithStreamServerMiddleware`, `rpc.WithStreamServerMiddleware` |
| `middleware.StreamClient` | around opening a stream | `WithStreamClientMiddleware`, `rpc.WithStreamClientMiddleware` |
| `middleware.Publisher` | before encoding an event | `pubsub.` or `jetstream.WithPublisherMiddleware` on the publisher |
| `middleware.Consumer` | around an event handler, for each delivery | `WithConsumerMiddleware` in `App`, `pubsub` and `jetstream` |

The first middleware is the outermost one. Panic recovery is always installed around the server and consumer chains.
Stream middleware can wrap the `ServerStream` or `ClientStream` to see single messages.

```go
func Validate() middleware.UnaryServer {
    return func(ctx context.Context, info middleware.RPCInfo, req proto.Message, next middleware.UnaryHandler) (proto.Message, error) {
        if v, ok := req.(interface{ Validate() error }); ok {
            if err := v.Validate(); err != nil {
                return nil, status.Wrap(status.InvalidArgument, err, "invalid request")
            }
        }
        return next(ctx, req)
    }
}
```

An idempotency check is a consumer middleware that returns nil without calling `next` for a known key. `Delivery` has the
stream, the sequence, the headers and the delivery number for this. Handlers get the same data with
`middleware.DeliveryFrom(ctx)`.

## Context propagation

| Value | Read | Goes on to calls and events made with the same context |
|---|---|---|
| request ID, attempt | `metadata.CallFrom(ctx)` | no, every call has its own |
| correlation ID | `metadata.CallFrom(ctx)` | yes |
| W3C trace context | `metadata.CallFrom(ctx)` | yes, unchanged; tracing middleware can replace it |
| metadata | `metadata.Incoming(ctx)` | no; send it explicitly with `metadata.AppendOutgoing` |

Metadata comes from the peer and is not an authenticated identity. Use NATS accounts and permissions, or verify a token in
middleware.

Ready-made logging, metrics, tracing and validation middleware is described in [Integrations](integrations.md).
