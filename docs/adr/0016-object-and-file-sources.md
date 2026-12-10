# 0016. Object and file sources deliver a reference

## Status

Accepted for 0.16.0, which is in review and not tagged.

## Context

A consumer group should be able to hand work to many workers when the work is "process this object" or "process this file". Copying the bytes through the server would make the server a second store, and a cursor over `ListObjects` `StartAfter` would claim an arrival order the bucket does not have.

## Decision

One crate, `diavasi-adapter-object`, registers kinds `s3` and `file`. The payload is a `diavasi.object.v1` JSON envelope: source id, key, identity, an opaque version, and a retrieval descriptor (`bucket` plus an optional endpoint, or `root_id` plus a relative path). There is no credential and no signed URL. The worker fetches the bytes itself and acks only after its own durable work. A missing object or a failed version check is a NACK (`missing` or `version_mismatch`). The server does not substitute a newer object.

The S3 client is Apache Arrow `object_store` 0.14.2 (Apache-2.0), feature `aws`, not the AWS SDK. 0.11.2 pulled `quick-xml` 0.37 (`RUSTSEC-2026-0194` and `RUSTSEC-2026-0195`). 0.14.2 depends on `quick-xml` 0.41, which closes both, so `deny.toml` has no advisory ignore for them. The builder is `AmazonS3Builder::new()` plus an allowlist of credential and region variables (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`, `AWS_REGION`, `AWS_DEFAULT_REGION`, `AWS_WEB_IDENTITY_TOKEN_FILE`, `AWS_ROLE_ARN`, `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI`, `AWS_CONTAINER_CREDENTIALS_FULL_URI`, `AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE`). 0.14.2 has the file form of the container authorization token and no raw `AWS_CONTAINER_AUTHORIZATION_TOKEN`. `AWS_ENDPOINT` and `AWS_ALLOW_HTTP` are not copied; the endpoint and HTTP policy come from the spec. A custom CA is added to client options that already carry proxy settings. `RetryConfig` retries transport failures. The outer loop retries only `Throttled`. Errors match `object_store::Error` variants. A `Generic` error uses the HTTP status from its source chain, not a search of the object key. The APIs this release calls are:

- `AmazonS3Builder::{new, with_config, with_bucket_name, with_region, with_endpoint, with_access_key_id, with_secret_access_key, with_token, with_virtual_hosted_style_request, with_retry, with_client_options, build}`
- `ClientOptions::{with_allow_http, with_proxy_url, with_proxy_excludes, with_root_certificate}` and `Certificate::from_pem`
- `ObjectStore::{list, list_with_offset, get_opts}` (`head` is `get_opts` with `head: true`; `put` is `ObjectStoreExt::put` on a concrete client)
- `ObjectMeta::{e_tag, version, size}` and `GetOptions::{if_match, version}`
- `GetOptions::{if_match, version}`

`list_with_offset` returns keys strictly greater than the offset. The trait does not promise order. S3 listings are lexicographic and the adapter sorts each page by key before emitting it. Continuation tokens stay inside one scan. The cursor is the last key.

An empty secret uses `from_env`. That reads access keys, a session token, the ECS container-credentials URI, web identity (`AWS_WEB_IDENTITY_TOKEN_FILE` and `AWS_ROLE_ARN`), and the instance metadata service. It does not read shared-config profiles or SSO. That is a narrower chain than the AWS CLI.

`object_store::path::Path` does not round-trip every key. `a//b` and `a/../b` fail `Path::parse` or do not come back unchanged. A key written through `Path` is percent-encoded, so a listing of `café` comes back as `caf%C3%A9`. `Path::parse` of the original spelling still succeeds. A sealed or monotonic run fails on a key that does not round-trip. `best_effort` list mode counts that key as a list error and skips it.

There is no version listing. A version id comes from a manifest entry or from `ObjectMeta::version` on a list result.

Local files do not use the `object_store` local backend. The adapter opens the root directory and then uses `rustix` (already in the lockfile). On Linux it tries `openat2` with `RESOLVE_BENEATH | RESOLVE_NO_MAGICLINKS | RESOLVE_NO_SYMLINKS` and falls back to a component walk on `ENOSYS`. On macOS it walks each component from the root file descriptor with `O_NOFOLLOW | O_DIRECTORY`. A string prefix is not the confinement check. The envelope carries `root_id` and the relative path, never the host path. Confinement covers the server's discovery only. The worker must open the same way (`read_confined`).

### Mode matrix

`source_spec.mode` picks discovery. `consumption_mode` picks the contract. Other pairs are rejected at create.

| source | mode | best_effort | monotonic | sealed | reconciled |
|---|---|---|---|---|---|
| s3 | list | yes | only with `ordering: producer_monotonic`; operator-asserted; directory buckets rejected | no | no |
| s3 | manifest | no | no | yes, pinned sha256 | no |
| s3 | relist | no | no | no | yes, snapshot domain |
| s3 | inventory | rejected | | | |
| file | walk | yes | only with `ordering: producer_monotonic`; operator-asserted | no | no |
| file | manifest | no | no | yes, pinned sha256 | no |
| file | rewalk | no | no | no | yes, snapshot domain |

Lexicographic order is not proof of monotonic arrival, so monotonic object and file groups report `OperatorAsserted`.

`inventory` is deferred. Community MinIO does not produce AWS Inventory reports, and this release has no AWS credentials in CI. Directory buckets, Object Lock, and real Inventory reports are untested.

### Identity and the manifest digest

The envelope's `identity` is `{"key", "version"}`, and `version` is omitted when there is none. A byte encoding of the same pair still separates the key and the version with a NUL; the JSON does not. When the listing carries a version id, that version is the version id. Otherwise it is the ETag. A file walk that asks for a digest, and a rewalk, put the content digest in `version`. In list or walk mode the cursor is the key or the relative path, so an overwrite of a key already passed is not seen again. `relist` and `rewalk` put the version or digest in a second ordering atom, and each epoch lists the whole prefix or root through `ReconcileDomain::Snapshot`. `lookback_keys` is not a window over byte keys.

`source_spec.manifest.sha256` is required for sealed mode and becomes `SourceBoundary::Snapshot`. Group create checks reachability only: one HEAD of the manifest, or one list object in list modes. A digest mismatch is caught on the first fetch, not at create. That fetch streams the manifest twice and holds one entry at a time. The first pass checks the digest, duplicate identities, the namespace, and that every key is under the prefix or root, and delivers nothing. The second pass is the delivery. On S3 it is a GET with `If-Match` on the ETag from the first pass, or the pinned version. On a file it re-reads the same descriptor from offset 0 and hashes again; a mismatch at the end is `version_mismatch`. Pages continue from the byte the previous page stopped on. After a restart the second pass skips forward once to the committed index. Sealed object and file groups are `OperatorAsserted`: create has not seen whether every entry has a version. A changed digest is a new run.

`bucket`, `prefix`, `root_id`, `mode`, and the manifest live in `source_spec`, which is fingerprinted. `config_json` is only how to connect.

## Consequences

Workers need their own credentials or a shared file root. A list-then-GET race and an overwrite behind the cursor are omissions in list and walk mode; reconciled mode exists so those can be found later. The ledger holds every identity under the prefix for a snapshot domain, so a large prefix can fill the ledger quota.

## Rejected

- The AWS SDK, because `object_store` already speaks the S3 API this release needs and keeps the license tree on Apache-2.0 and MIT.
- Copying object bytes into the group, because the product is the reference and the ack after the worker's own write.
- `StartAfter` as a monotonic cursor, because key order is not arrival order.
- The `object_store` local backend for files, because it does not offer `openat2` / `O_NOFOLLOW` confinement.
- `lookback_window` on byte keys, because a one-key window is not a prefix scan.
- Inventory as the only reconciled source, because it cannot be tested here and it is a report of a past bucket, not the bucket.
