# Stage 16 — Object and file consumption

This walkthrough runs a TLS MinIO, a sealed manifest, two workers, one version mismatch that is quarantined and redriven, and the same shape on a local directory.

Prerequisites: Docker, `python3`, `openssl`, `curl`, and a built workspace. From the repository root:

```bash
./scripts/stage-16-tutorial.sh
```

The script generates a CA and a server certificate, starts MinIO with that certificate, uploads two objects and a manifest, and starts `diavasi`. The source spec pins the manifest's sha256. Groups are created with `batch_max_records` 1, so a NACK applies to that one record. Two `object_fetch` workers join. The script then overwrites the first object so its ETag no longer matches the manifest, and the worker NACKs `version_mismatch`. Restoring the original bytes restores MinIO's content-MD5 ETag, so the manifest validator matches again. `group redrive` delivers that identity again and the worker acks it. The redriven identity is no longer in quarantine.

The file half writes a directory, a manifest, and a group with `root_id` `docs`. One file is replaced so its checksum no longer matches. The worker NACKs, the file is restored, and the identity is redriven.

What this does not show: AWS Inventory, directory buckets, and Object Lock. Those are untested. List mode will not notice an overwrite of a key it has already passed; that case is the `relist` mode, covered by the adapter tests when `MINIO_ENDPOINT` is set.
