# Wire protocol, version 1

Bodies are plain protobuf. Everything else is in NATS headers, whose names are case-sensitive. The byte-exact examples in
[internal/protocol/testdata](../internal/protocol/testdata) are tested.

## Common headers

| Header | Meaning |
|---|---|
| `Protonats-Version` | `1`. A message without it is accepted as version 1, another value is refused |
| `Protonats-Request-Id` | identifies a call, the same for all attempts, or an event |
| `Protonats-Correlation-Id` | shared by everything one operation causes; defaults to the request ID |
| `traceparent`, `tracestate` | W3C Trace Context; invalid values are ignored |
| `Protonats-Meta-<key>` | metadata, repeatable. Keys consist of `a-z 0-9 - _ .` |

Identifiers are at most 128 visible ASCII characters. Metadata values and error texts are percent-encoded UTF-8: every byte
except visible ASCII, and `%` itself, becomes `%XX`. All headers of a message together are limited to 16 KiB.

## RPC request

A NATS request to the method's subject with the encoded input message and, additionally:

| Header | Meaning |
|---|---|
| `Protonats-Timeout` | remaining time budget in whole milliseconds, at least 1. It is relative, so clocks need not agree |
| `Protonats-Attempt` | attempt number, starting with 1 |

## RPC response

| Header | Meaning |
|---|---|
| `Protonats-Version`, `Protonats-Request-Id` | as above; the ID is empty when the request's headers were invalid |
| `Protonats-Status` | decimal status code; `0` is success |
| `Protonats-Message` | percent-encoded error message, at most 2 KiB before encoding |

The body is the output message on success. For an error it is empty or a `protonats.v1.ErrorDetails`. A response without a valid
version and status is treated as corrupt.

An unknown request version is answered with `12` (Unimplemented).

Status codes: 0 OK, 1 Canceled, 2 Unknown, 3 InvalidArgument, 4 DeadlineExceeded, 5 NotFound, 6 AlreadyExists,
7 PermissionDenied, 8 ResourceExhausted, 9 FailedPrecondition, 10 Aborted, 11 OutOfRange, 12 Unimplemented, 13 Internal,
14 Unavailable, 15 DataLoss, 16 Unauthenticated.

## Events

The encoded message with the common headers and `Protonats-Message-Type`, the full protobuf name. A consumer refuses an event
with another type; a missing type is accepted. JetStream publishers also set `Nats-Msg-Id` and `Nats-Expected-Stream`.

Dead letters keep the payload and add `Protonats-Dlq-Stream`, `-Subject`, `-Durable`, `-Sequence`, `-Reason` (`dead_letter`,
`max_attempts` or `undecodable`), `-Error` (percent-encoded), `-Deliveries`, `-Time` and `-Published-At` (RFC 3339).

## Calling a method with plain nats.go

```go
body, err := proto.Marshal(&usersv1.GetUserRequest{Id: "42"})
if err != nil {
    return err
}
req := nats.NewMsg("rpc.users.v1.UserService.GetUser")
req.Data = body
req.Header.Set("Protonats-Version", "1")
req.Header.Set("Protonats-Timeout", "2000")
resp, err := nc.RequestMsg(req, 2*time.Second)
if err != nil {
    return err
}
if code := resp.Header.Get("Protonats-Status"); code != "0" {
    return fmt.Errorf("status %s: %s", code, resp.Header.Get("Protonats-Message"))
}
var user usersv1.User
return proto.Unmarshal(resp.Data, &user)
```

The headers may be left out. An event is read by unmarshaling the body of a message from its subject or stream.
