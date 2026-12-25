# Changelog

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), versions follow
[Semantic Versioning](https://semver.org/). See the [compatibility policy](docs/compatibility.md).

## [Unreleased]

This will be v1.0.0, the first release. It contains what the roadmap lists for v0.1, v0.2 and v1.0.

### Added

- `protoc-gen-go-protonats` for Buf and protoc, and the `protonats.v1` options.
- Unary RPC over NATS Core with deadlines, retries, typed errors and load limits.
- Server streaming with flow control, heartbeats, cancellation and detection of lost messages and peers.
- Subject templates: events whose subjects contain message fields.
- Typed publishers and subscriptions for NATS Core.
- JetStream publishers and durable pull consumers with automatic and manual acknowledgement, heartbeats and a dead-letter
  stream.
- Topology plans with the modes Auto, Validate and Manual.
- Configuration from protobuf, YAML, environment and Go code.
- Middleware for RPC clients, RPC servers, streams, publishers and consumers.
- `middleware/logging` for slog, and the modules `contrib/otel`, `contrib/prometheus` and `contrib/protovalidate`.
- `health` with HTTP handlers for liveness and readiness; `App.Live` and `App.Ready`.
- `protoc-gen-protonats-asyncapi`, which writes an AsyncAPI document, `topology.json` and `subjects.md`.
- The `protonats` command: init, generate, validate, inspect, topology show, diff and apply.
- `protonats.App` for the lifecycle of a process.
