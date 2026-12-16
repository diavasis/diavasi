# Tutorial: Stage 17 read-only web console

The console is the same control plane you already call with `curl`. It does not pause, resume, drain, or redrive. Those stay CLI commands, and the page prints the command.

Related: [ADR 0017](../adr/0017-read-only-web-console.md), [HTTP API](../api.md).

## Start the demo

```bash
docker compose -f deploy/console/compose.yaml up --build
```

Open `http://127.0.0.1:7700/console`. The shell has no group names. Paste `demo-token` (or `DIAVASI_API_TOKEN` if you set one). The form does not POST. The page then loads the overview. `docker compose -f deploy/console/compose.yaml down -v` drops the data so the next start seeds again.

```mermaid
flowchart LR
  browser[Browser]
  shell[GET /console]
  fragments[GET /console/fragments]
  api[GET /v1]
  service[ControlService]
  samples[samples]
  store[store]
  browser --> shell
  browser --> fragments
  fragments --> service
  api --> service
  service --> samples
  service --> store
```

## Find the group that needs attention

The overview tiles are running groups, delivered and acked records per second, checkpoint lag, and the quarantine total. A quarantine total above zero is marked as danger. The Source column is the connection id, with the adapter kind under it.

![Console overview. Five of eight groups are running, checkpoint lag is 216, and three records are quarantined. docs-index has failed, invoices-export is waiting for a consumer, and readings is running on scylla-app.](../screenshots/diavasi-Screenshot-ui-overview.png)

Open Groups and choose Needs attention. A group is in that list when its lifecycle or outcome is failed, it is waiting for a consumer, it has a quarantine row, or its last source error is less than ten minutes old. Attention is sorted first, then the name.

![Groups page with Needs attention selected. docs-index is Failed with two quarantined records, invoices-export is waiting for a consumer, and orders-search has one quarantined record.](../screenshots/diavasi-Screenshot-ui-groups.png)

## Sources

Sources lists each connection: its id, its kind, whether the secret is sealed, and the groups that read it.

![Sources page. mongo-app, pg-main, redis-bus, and scylla-app each show a sealed secret and the groups that read them.](../screenshots/diavasi-Screenshot-ui-sources.png)

## Progress and consumers

Open the group. The summary tab is a 20-cell bar. Six cells stay the not-fetched tail. The other fourteen scale committed, in flight, and buffered. The label is the rows-left estimate and its age, or "unknown" when there is no estimate. A diagnostics poll does not ask the source. Open the details under the bar for provenance, outcome, fingerprint, cursors, and totals. Pause, resume, and drain are printed as commands.

![Group readings on the summary tab. The progress bar shows 2144 committed, 16 in flight, and 200 buffered, with the not-fetched tail marked unknown. Pause, resume, and drain are shown as CLI commands.](../screenshots/diavasi-Screenshot-ui-group-detail.png)

The consumers tab lists who has joined, how many records they hold, and their ack rate over five seconds. Rates are process-local. A restart shows zero until two samples exist.

## A quarantined identity

Open Quarantine. The count in the tab is the durable row count. Each row shows the identity, the reason, when it was quarantined, the last note, and the attempt history inside the details. The exact command is:

```text
diavasi group redrive GROUP --identity '[...]'
```

Copy that command and run it in a shell that has `DIAVASI_API_TOKEN` and `DIAVASI_URL` pointed at this server. Reload the quarantine tab. The row is gone. The redrive audit tab shows the action, without the connection secret.

Stage 15 produces a quarantine row from a poison NACK. Stage 16 produces one from an object version mismatch. Either row is enough to walk this page. The console never shows the record body, the connection `config_json`, or the secret.
