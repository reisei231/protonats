# Changelog

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), versions follow
[Semantic Versioning](https://semver.org/). Before v1.0, minor versions may contain breaking changes; they are listed here.

## [Unreleased]

### Added

- `protoc-gen-go-protonats` for Buf and protoc, and the `protonats.v1` options.
- Unary RPC over NATS Core with deadlines, retries, typed errors and load limits.
- Typed publishers and subscriptions for NATS Core.
- JetStream publishers and durable pull consumers with automatic and manual acknowledgement, heartbeats and a dead-letter
  stream.
- Topology plans with the modes Auto, Validate and Manual.
- Configuration from protobuf, YAML, environment and Go code.
- Middleware for RPC clients, RPC servers, publishers and consumers.
- `protonats.App` for the lifecycle of a process.
