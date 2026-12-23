# Testing

```sh
task tools        # pinned tools, into .bin
task ci           # generated code, linters, tests with -race, the standalone project (needs protoc)
task test         # tests only
task fuzz         # wire format decoders
task bench
```

The repository contains several Go modules. Unit tests are in the root module. `integration` is separate, because the embedded
NATS server needs a newer Go version and must not become a dependency of the library. It covers RPC, Core, JetStream, the
three topology modes, restarts and outages, and the generator: the checked-in code of the examples and of
`integration/gen` is its golden output. After changing the generator, run `task generate` and review the difference.

After an intended change of the wire format, run `go test ./internal/protocol -run Golden -update`. That is a breaking change
once a version has been released.

## Your own handlers

Handlers are plain methods, so most tests need no NATS. Use `metadata.NewIncoming` and `middleware.WithDelivery` to build a
context. For tests with a server, embed `github.com/nats-io/nats-server/v2/server` as in
[integration/helpers_test.go](../integration/helpers_test.go).

## Benchmarks

`task bench` measures one sequential caller, one embedded server, client and server in one process, 4-byte payloads over
loopback. `BenchmarkPlainRequest` does the same work with nats.go and protobuf only. Example results from one run on a virtual
machine with 8 vCPUs (Go 1.27.5, NATS 2.15.4, `-benchtime 2s`):

| Benchmark | Time | Allocations |
|---|---|---|
| RPC | 73.7 µs | 73 |
| Plain request | 67.3 µs | 33 |
| Core publish | 2.2 µs | 14 |
| JetStream publish, confirmed, file storage | 55.5 µs | 68 |
| JetStream consume, 64 workers, including asynchronous publishing | 13.0 µs | 65 |

These are single measurements on a shared machine. Use them for orientation and measure your own workload.
