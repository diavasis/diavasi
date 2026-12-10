# Tutorial: Stage 16 object and file consumption

This tutorial runs a TLS MinIO, a sealed manifest, one worker, a version mismatch that is quarantined and redriven, and the same shape on a local directory. Related: [ADR 0016](../adr/0016-object-and-file-sources.md), [object adapter](../adapters/object.md).

Prerequisites: Docker, `python3`, `openssl`, `curl`, and a built workspace. From the repository root the whole walkthrough is:

```bash
./scripts/stage-16-tutorial.sh
```

Success is the last line, `stage16 ok`. The sections below are the steps that script runs, the output that matters, and what it shows. `batch_max_records` is 1, so a NACK applies to that one record. The data plane NACKs a batch.

## 1. Certificate and MinIO

The script writes a two-day CA and a localhost certificate, then starts the pinned MinIO image with `HOME=/minio-home` and the certificate mounted at `/minio-home/.minio/certs`. Readiness is:

```bash
curl -sf --cacert "$ROOT/ca.crt" "https://127.0.0.1:${MINIO_PORT}/minio/health/live"
```

The bucket is created with the pinned `mc` image. On macOS the container reaches the published port through `host.docker.internal`. On Linux it uses the host network.

```bash
docker run --rm --entrypoint mc "$MC_IMAGE" --insecure mb --ignore-existing local/diavasi
```

What it shows: MinIO is serving HTTPS, and the bucket `diavasi` exists. The script exits if the health check does not succeed.

## 2. Seed two objects and start the server

`object_seed` puts `docs/a.txt` (`alpha`) and `docs/b.txt` (`bravo`) and a sealed manifest. It prints one JSON object with the manifest key, its sha256, and the first object's ETag. `diavasi serve` listens on an ephemeral port and writes `dataplane-ca.crt` next to the store. The connection secret is the MinIO access key.

What it shows: the source spec can pin the manifest digest the seed just printed.

## 3. Sealed object group, then a mismatch

The script adds an `s3` connection and creates the group:

```bash
diavasi group create --group-id objects --connection-id s3main \
  --source-json "$SPEC" --consumption-mode sealed \
  --batch-max-records 1 --batch-timeout-ms 5000
```

It then overwrites `docs/a.txt` with `changed` and starts one `object_fetch` worker, then `group start objects`. The worker log contains:

```text
nack version_mismatch
```

`diavasi group quarantine objects` then prints JSON whose `entries` array is non-empty. The script prints `quarantine 1`.

What it shows: the manifest named the old ETag. The worker refused the new bytes, and the identity is quarantined. The server did not substitute the new object.

## 4. Restore and redrive

Putting `alpha` back restores MinIO's content-MD5 ETag, so the manifest validator matches again. The script starts a second worker and redrives the quarantined identity:

```bash
diavasi group redrive objects --identity "$IDENTITY"
```

`$IDENTITY` is the ledger identity from the quarantine row, not the envelope's display key. The worker log contains a line matching `^ack `, and a later `group quarantine objects` no longer lists that identity.

What it shows: redrive delivers the same identity again after the bytes match, and the quarantine row is gone. A line that merely contains `ack ` is not enough; the script requires `ack` at the start of the line, so a `nack` does not count.

## 5. The same shape on a directory

The script writes `docs/a.txt` and `docs/b.txt` under a root, a manifest whose entries carry a sha256 checksum, and a `file` connection with an empty secret. It replaces `a.txt` before the worker runs. The worker log contains `nack version_mismatch`. Restoring `alpha` and redriving produces `^ack `, and the identity leaves quarantine.

What it shows: a replaced file is a mismatch when the manifest entry has a checksum and the worker compares it. The manifest digest itself pins the manifest bytes, not the file bodies.

## What this does not show

- AWS Inventory, directory buckets, and Object Lock. Those are untested.
- List mode. A forward list does not return to a key it has already passed. That case is `relist`.
