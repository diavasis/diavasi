# Tutorial: Stage 17 read-only web console

The console is the same control plane you already call with `curl`. It does not pause, resume, drain, or redrive. Those stay CLI commands, and the page prints the command.

Related: [ADR 0017](../adr/0017-read-only-web-console.md), [HTTP API](../api.md).

## Start the server you already use

Stage 15's Postgres walkthrough and stage 16's object walkthrough both run `diavasi serve`. Add `--console` to that process. The flag is off unless you set it. The binary ships the console; a library build does not compile it unless the `console` feature is on.

```bash
export DIAVASI_API_TOKEN=dev-token
diavasi serve --store ./diavasi-data --console
```

Open `http://127.0.0.1:7700/console`. The shell has no group names. Paste the token into the form. The form does not POST. The page then loads the overview.

## Find the group that needs attention

The overview tiles are running groups, delivered and acked records per second, checkpoint lag, and the quarantine total. A quarantine total above zero is marked as danger.

Open Groups and choose Needs attention. A group is in that list when its lifecycle or outcome is failed, it is waiting for a consumer, it has a quarantine row, or its last source error is less than ten minutes old. Attention is sorted first, then the name.

## Progress and consumers

Open the group. The summary tab is a fixed-width bar: committed, in flight, buffered, and, only when the run is sealed and the boundary is finite, the rows not yet fetched. That last number is published by the runtime on its own timer. A diagnostics poll does not ask the source.

The consumers tab lists who has joined, how many records they hold, and their ack rate over five seconds. Rates are process-local. A restart shows zero until two samples exist.

## A quarantined identity

Open Quarantine. The count in the tab is the durable row count. Each row shows the identity in a monospace cell. Expand the row for the attempt history and the exact command:

```text
diavasi group redrive GROUP --identity '[...]'
```

Copy that command and run it in a shell that has `DIAVASI_API_TOKEN` and `DIAVASI_URL` pointed at this server. Reload the quarantine tab. The row is gone. The redrive audit tab shows the action, without the connection secret.

Stage 15 produces a quarantine row from a poison NACK. Stage 16 produces one from an object version mismatch. Either row is enough to walk this page. The console never shows the record body, the connection `config_json`, or the secret.
