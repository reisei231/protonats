# Tools

`buf generate` with `protoc-gen-go-protonats` is all a project needs. The two programs below are optional.

## Documentation plugin

```sh
go install github.com/reisei231/protonats/cmd/protoc-gen-protonats-asyncapi@latest
```

```yaml
# buf.gen.yaml
  - local: protoc-gen-protonats-asyncapi
    out: docs
    strategy: all # one set of files for all directories
    opt: [title=Billing API, version=1.2.0]
```

| File | Contents |
|---|---|
| `asyncapi.yaml` | an AsyncAPI 3.0.0 document |
| `topology.json` | streams, consumers and key-value buckets with the values the contracts declare |
| `subjects.md` | tables of subjects, methods, events, consumers and streams |

In the AsyncAPI document `receive` and `send` are seen from the application that implements the contracts. RPC methods are
request/reply operations, published events are `send`, consumers are `receive`. Subject templates become channel parameters,
with `.` replaced by `_` in their names. Schemas describe the ProtoJSON form of the messages; the messages on the wire are
binary protobuf, which the content type `application/protobuf` states. Settings without an AsyncAPI field, such as retries,
acknowledgement and dead letters, are in `x-protonats` extensions.

The files describe contracts. YAML, ENV and Go settings of a deployment are not in them.

## Command line

```sh
go install github.com/reisei231/protonats/cmd/protonats@latest
```

| Command | Does |
|---|---|
| `protonats init [dir]` | writes `buf.yaml`, `buf.gen.yaml`, `protonats.yaml` and a sample contract if they are missing, and refreshes the copied options in `third_party/protonats` |
| `protonats generate` | runs `buf generate` with the same arguments |
| `protonats validate [input]` | checks contracts and, with `--config FILE` and `--env`, the configuration |
| `protonats inspect [input]` | prints services, events, consumers and streams; `--format json` for programs |
| `protonats topology show [input]` | prints the declared topology |
| `protonats topology diff [input]` | compares it with a server; exit status 3 means differences |
| `protonats topology apply [input]` | creates missing resources and applies safe changes, like the mode Auto |
| `protonats version` | prints the version |

Only `topology diff` and `topology apply` connect to a server. `input` is what `buf build` accepts, by default the current
directory; `--path` limits it to files. Without Buf, use `--descriptor-set` with a file made by
`protoc --include_imports --include_source_info -o set.binpb`. protoc does not mark imported files, so all files of such a set
count as your own, except the well-known types and the Protonats options.

`topology` commands own the streams of the files they are given, so limit the input to your contracts. Streams of imported
files are external. The server comes from `--server`, the configuration, `NATS_URL` or `nats://127.0.0.1:4222`, in this order;
`--creds` names a credentials file. Unsafe changes need `--allow-unsafe STREAM` or `--allow-unsafe STREAM/durable`, see
[Topology](topology.md).

A deployment can run `protonats topology apply` once and start the applications in the mode Validate or Manual, so that they
need no permission to change streams.
