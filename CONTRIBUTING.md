# Contributing

1. Install Go 1.27 or newer, [Task](https://taskfile.dev) and protoc 37.1. Run `task tools` for everything else.
2. Discuss larger changes in an issue first. The [roadmap](README.md#features-by-version) says what belongs to which version.
3. Add tests. Behavior that depends on NATS is tested against the embedded server in `integration`.
4. Run `task generate` after changing the schemas or the generator, and `task ci` before opening a pull request.
5. Describe user-visible changes in `CHANGELOG.md` and `docs/`.

Code, comments and documentation are in English.

## Compatibility

- The wire format and the option schemas change only compatibly. `task breaking` compares the schemas with the main branch.
- The full policy is in [docs/compatibility.md](docs/compatibility.md).
- Generated code refers to `GeneratedCodeV1` in the runtime packages. An incompatible change of the generated API replaces the
  constant, so that old code fails to compile with a clear message.

## Releases

Maintainers update `CHANGELOG.md`, tag the commit `vX.Y.Z` and push the tag. The modules in `contrib` need tags of their
own on the same commit: `contrib/otel/vX.Y.Z`, `contrib/prometheus/vX.Y.Z`, `contrib/protovalidate/vX.Y.Z`. Before that,
set their `require` of the root module to `vX.Y.Z`. The release workflow builds a draft on GitHub. Publishing the draft,
and pushing `proto/` to the Buf Schema Registry with `buf push proto`, are manual steps. Before the first release, check
the extension numbers in [docs/options.md](docs/options.md).
