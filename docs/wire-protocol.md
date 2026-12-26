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

The body is the output message on success. For an error it is empty or a `protonats.v1.ErrorDetails`. A response without
a valid version and status is treated as corrupt.

An unknown request version is answered with `12` (Unimplemented).

Status codes: 0 OK, 1 Canceled, 2 Unknown, 3 InvalidArgument, 4 DeadlineExceeded, 5 NotFound, 6 AlreadyExists,
7 PermissionDenied, 8 ResourceExhausted, 9 FailedPrecondition, 10 Aborted, 11 OutOfRange, 12 Unimplemented, 13 Internal,
14 Unavailable, 15 DataLoss, 16 Unauthenticated.

A server answers a unary request to a streaming method, and the reverse, with `12`.

## Server streaming

The client subscribes to a new inbox and publishes the request to the method's subject with this inbox as the reply subject.
All frames carry `Protonats-Version` and `Protonats-Stream`, the kind of the frame.

| Header | Meaning |
|---|---|
| `Protonats-Stream` | `open`, `ack`, `cancel` from the client; `accept`, `data`, `heartbeat`, `end` from the server |
| `Protonats-Stream-Id` | chosen by the server, on every frame except `open` |
| `Protonats-Stream-Seq` | decimal number, see below; on every frame except `open` |
| `Protonats-Stream-Window` | messages the client accepts ahead of its acknowledgements, on `open` and `accept` |
| `Protonats-Stream-Idle-Timeout` | milliseconds, on `open` and `accept` |
| `Protonats-Stream-Control` | subject for the client's frames, on `accept` |

1. **open** is an RPC request with a window and an idle timeout. `Protonats-Timeout` is optional and limits the whole stream.
2. The server refuses with an ordinary RPC response, without `Protonats-Stream`, or sends **accept**. It may lower the window
   (maximum 65536) and move the idle timeout into the range from 300 ms to 10 minutes. The values of `accept` count. The
   sequence number is 0.
3. **data** frames have the numbers 1, 2, 3… and an encoded output message as body. The server keeps the difference
   between the last sent and the last acknowledged number at or below the window.
4. **ack** carries the number of the last message the application has consumed. It is cumulative. Clients send it at the
   latest after half a window, and at least every third of the idle timeout, even if the number has not changed.
5. **heartbeat** is sent when the server has sent nothing else for a third of the idle timeout. Its number is that of the last
   data frame.
6. **end** is the last frame and has the headers and the body of an RPC response with the final status; the number is
   that of the last data frame. A success has an empty body.
7. **cancel** ends the stream early. The server cancels the handler and sends nothing more. The number is ignored.

A client that sees an unexpected number has lost messages. It sends `cancel` and reports `15` (DataLoss). A side that hears
nothing for the idle timeout gives the stream up; the client then also sends `cancel`. Frames with another stream ID and acks
above the last sent number are ignored. The accept frame can arrive after the client has given up; the client then answers it
with `cancel`.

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
