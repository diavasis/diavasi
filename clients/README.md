# Client tools

Thin clients of `diavasi.data.v1`. They connect with TLS, send a bearer token, join a group, yield batches, and ack by `batch_id`. The server owns the cursor. The contract is [ADR 0012](../docs/adr/0012-client-sdks.md).

Each client is its own repository at version 0.1.0. That is the first publish of the libraries. `proto/data.proto` in those repositories is the copy of [crates/diavasi-core/proto/data.proto](../crates/diavasi-core/proto/data.proto) from server tag `v0.13.0`. Server `v0.15.0` only adds optional fields (`attempt_id`, lease deadline) and enables `Nack`; ACK with `attempt_id=0` stays compatible. Push those repositories before Compose or `clients/scripts/compat.sh` can clone them.

| Language | Repository | Install 0.1.0 | Compose profile |
| --- | --- | --- | --- |
| Elixir | [diavasi-elixir](https://github.com/diavasis/diavasi-elixir) | Hex `{:diavasi_client, "~> 0.1.0"}` | `elixir` |
| Rust | [diavasi-client](https://github.com/diavasis/diavasi-client) | crates.io `diavasi-client = "0.1.0"` | `rust` |
| Python | [diavasi-python](https://github.com/diavasis/diavasi-python) | PyPI `pip install diavasi-client==0.1.0` | `python` |
| Go | [diavasi-go](https://github.com/diavasis/diavasi-go) | `go get github.com/diavasis/diavasi-go@v0.1.0` | `go` |
| JavaScript | [diavasi-js](https://github.com/diavasis/diavasi-js) | npm `npm install @diavasi/client@0.1.0` | `js` |
| Java | [diavasi-java](https://github.com/diavasis/diavasi-java) | Maven `io.github.diavasis:diavasi-client:0.1.0` | `java` |
| C# | [diavasi-dotnet](https://github.com/diavasis/diavasi-dotnet) | NuGet `Diavasi.Client` 0.1.0 | `csharp` |
| C | [diavasi-c](https://github.com/diavasis/diavasi-c) | git tag `v0.1.0` | `c` |
| Zig | [diavasi-zig](https://github.com/diavasis/diavasi-zig) | git tag `v0.1.0`, submodule of `diavasi-c` | none |

The Elixir guide shows a GenServer consumer, `Task.async/1`, Flow, GenStage, and Broadway. The Livebook is [notebooks/demo.livemd](https://github.com/diavasis/diavasi-elixir/blob/main/notebooks/demo.livemd) in that repository.

```bash
./clients/scripts/compat.sh
```

That script starts `diavasi serve` with a synthetic group, clones the client repositories (tag `v0.1.0`, or the default branch until that tag exists), and runs every SDK that is installed. `DIAVASI_SDK_REQUIRE=1` fails the run when a toolchain is missing. CI uses that flag. `DIAVASI_SDK_ROOT` points the script at checkouts you already have.

## A local server

From the server repository:

```bash
cargo build -p diavasi
mkdir -p /tmp/diavasi-sdk
./target/debug/diavasi serve \
  --bind 127.0.0.1:7700 --data-bind 127.0.0.1:7710 \
  --store /tmp/diavasi-sdk/state --token sdk-demo
```

The data-plane CA is `/tmp/diavasi-sdk/dataplane-ca.crt`. Create a synthetic group, then start it:

```bash
curl -fsS -X POST -H "Authorization: Bearer sdk-demo" \
  http://127.0.0.1:7700/v1/groups/demo/pause || true
curl -fsS -X DELETE -H "Authorization: Bearer sdk-demo" \
  http://127.0.0.1:7700/v1/groups/demo || true
curl -fsS -H "Authorization: Bearer sdk-demo" -H "content-type: application/json" \
  -d '{"group_id":"demo","total_records":8,"payload_size":8,"max_buffer_records":64,"max_buffer_bytes":65536,"batch_max_records":4,"batch_timeout_ms":200,"ordering_contract":"synthetic-u64"}' \
  http://127.0.0.1:7700/v1/groups
curl -fsS -X POST -H "Authorization: Bearer sdk-demo" \
  http://127.0.0.1:7700/v1/groups/demo/start
```

Delete returns 409 while the group is running, so pause it first. `POST .../start` on a group that already exists resumes its cursor. It does not rewind a synthetic group that has already delivered every record. A client waiting for those 8 records then stays on the stream, receives only heartbeats, and prints nothing. Pause, delete, create, and start the group before the next run. Each client README has the same reset in its Run section.

## Compose demos

```bash
docker compose -f clients/docker-compose.yml --profile python up --abort-on-container-exit
```

The same shape works for `elixir`, `rust`, `go`, `js`, `java`, `csharp`, and `c`. Client images build from the GitHub repositories. `--profile all` starts every demo. The server writes the data-plane CA onto a volume and creates the synthetic group `demo`. No database container is involved.

The published server image is separate from that Compose file and from the database lab in the root `docker-compose.yml`. On a release tag the workflow pushes `ghcr.io/diavasis/diavasi:<version>` and `:latest`, built from the linux-x86_64 release binary.

```bash
docker run --rm -p 7700:7700 -p 7710:7710 \
  -e DIAVASI_API_TOKEN=secret \
  ghcr.io/diavasis/diavasi:0.15.0
```

## Notebooks

```bash
docker compose -f clients/docker-compose.yml --profile notebook up
```

JupyterLab is on port 8888. Kernels: Python (`ipykernel`), Rust (`evcxr_jupyter`), Go (`gophernotes`), JavaScript and TypeScript (`tslab`), Java (`IJava`), and C# (`dotnet-interactive`). The first image build takes a long time. C and Zig have no Jupyter kernel. Elixir is the Livebook in `diavasi-elixir`. CI does not build this image.

The Stage 0 TCP bench clients remain in the Python and Elixir repositories. They speak a different protocol from `data.proto`.
