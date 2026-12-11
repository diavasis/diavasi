# Object and file sources

Kinds `s3` and `file` deliver a reference envelope (`diavasi.object.v1`). The server lists keys or walks a directory. The worker downloads or opens the bytes and acks after its own durable work. See [ADR 0016](../adr/0016-object-and-file-sources.md).

## Mode matrix

| source | `source_spec.mode` | best_effort | monotonic | sealed | reconciled |
|---|---|---|---|---|---|
| s3 | `list` | yes | `ordering: producer_monotonic` required; operator-asserted; `bucket_type: directory` rejected | no | no |
| s3 | `manifest` | no | no | yes, `manifest.sha256` required | no |
| s3 | `relist` | no | no | no | yes |
| file | `walk` | yes | `ordering: producer_monotonic` required; operator-asserted | no | no |
| file | `manifest` | no | no | yes, `manifest.sha256` required | no |
| file | `rewalk` | no | no | no | yes |

`inventory` is rejected. AWS Inventory is untested, so the mode is not offered.

Group create checks that the bucket or manifest answers. It does not read the manifest body. A digest mismatch is reported on the first fetch. Sealed object and file groups are operator-asserted, because that fetch is also the first time an entry without a version is visible.

List and walk cursors are the key or the relative path. An overwrite of a key already passed is not delivered again. `relist` and `rewalk` scan the whole prefix or root each epoch and treat a new version or digest as a new identity. A list followed by a GET can still race: the bytes can change, or disappear, after the list. The worker sees that as `missing` or `version_mismatch`. Those NACK reasons are worker-side. `diavasi_object_source_errors_total` counts server-side discovery failures only.

## S3 connection

`config_json` holds `endpoint`, `region`, `path_style`, `allow_http` (default false), and an optional `ca_pem` path. The secret is `{"access_key_id","secret_access_key","session_token?"}` or empty. An empty secret does not call `AmazonS3Builder::from_env()`. The client copies only these variables, when they are set: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`, `AWS_REGION`, `AWS_DEFAULT_REGION`, `AWS_WEB_IDENTITY_TOKEN_FILE`, `AWS_ROLE_ARN`, `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI`, `AWS_CONTAINER_CREDENTIALS_FULL_URI`, `AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE`. `object_store` 0.14.2 has the file form of the container token and no raw `AWS_CONTAINER_AUTHORIZATION_TOKEN`. `AWS_ENDPOINT`, `AWS_ALLOW_HTTP`, and other endpoint or transport variables are ignored. The endpoint and HTTP policy come from `config_json`. If none of the credential variables are set, the builder still uses instance metadata. Shared-config profiles and SSO are not read. `HTTPS_PROXY`, `HTTP_PROXY`, and `NO_PROXY` are applied on the same client options as `ca_pem`, so a custom CA does not drop the proxy.

`source_spec` holds `bucket`, `prefix`, `mode`, and the manifest. Those fields are part of the run fingerprint. Connection settings are not.

Writers that build keys with `object_store::path::Path::from` store a percent-encoded key: `café` becomes the ASCII key `caf%C3%A9`. `Path::parse` keeps the original spelling, and a listing then returns `café`. A manifest entry whose key `Path::parse` cannot represent (`a//b`, `a/../b`) is rejected. List mode returns the key the service listed.

Least privilege, one statement per mode:

- `list` and `relist`: `s3:ListBucket` on the bucket, with `s3:prefix` equal to the source prefix, and `s3:GetObject` on that prefix. Listing uses `ListBucket`. A redrive HEADs the object, and S3 authorizes HEAD as `s3:GetObject`.
- `manifest`: `s3:GetObject` on the manifest key, and `s3:GetObjectVersion` when the manifest sets `version_id`.
- Workers that GET the envelope's key need `s3:GetObject` on that prefix, and `s3:GetObjectVersion` when the envelope carries a version id.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:ListBucket"],
      "Resource": "arn:aws:s3:::diavasi",
      "Condition": {"StringLike": {"s3:prefix": ["docs/*"]}}
    },
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": "arn:aws:s3:::diavasi/docs/*"
    }
  ]
}
```

Add `s3:GetObjectVersion` on the same object ARN when the bucket is versioned.

## Files

`config_json.root` is an absolute directory. `source_spec.root_id` is the name the envelope carries. Workers map `root_id` to their own mount. The server opens the root directory and refuses `..`, absolute segments, and symlinks. On Linux it uses `openat2` with `RESOLVE_BENEATH` when the syscall exists. On macOS it walks components with `O_NOFOLLOW`.

Names the filesystem cannot represent as UTF-8 are skipped in `best_effort` and fail a sealed or monotonic run. Hidden names are included unless `skip_hidden` is true. A name ending in `partial_suffix` (default `.partial`) is ignored: write to a partial name, then rename into place. Hard links are separate entries. Permission errors fail the walk in every mode.

The cursor is full-path byte order, not a depth-first walk. Directory names sort with a trailing `/`, so the file `a-b` sorts before `a/b`.

## TLS MinIO

`deploy/minio/compose.yaml` is a sample, not what the stage-16 tutorial starts. The tutorial runs the same image with `docker run`, `HOME=/minio-home`, and the certificate mounted at `/minio-home/.minio/certs`. The compose file runs that image as uid 1000 with the same certificate path. An `mc` init creates the bucket and a user that can list and get only `docs/`. `/data` is a tmpfs, so the bucket is empty after a restart. A run of this file reached `https://127.0.0.1:9443/minio/health/live` and the init container exited 0. Generate `deploy/minio/certs/public.crt` and `private.key` before `docker compose up`; the directory is not in the repository. Plain HTTP for local tests is the `minio` service in the repository `docker-compose.yml` (`127.0.0.1:9000`, bucket `diavasi`). HTTP requires `allow_http: true`.

## Envelope

```json
{
  "schema": "diavasi.object.v1",
  "source_id": "docs",
  "key": "docs/a.txt",
  "identity": {"key": "docs/a.txt", "version": "etag-value"},
  "version": "etag-value",
  "size": 5,
  "checksum": "optional-sha256",
  "retrieval": {"kind": "object", "bucket": "diavasi", "endpoint": "https://127.0.0.1:9443"}
}
```

A file envelope uses `"retrieval": {"kind": "file", "root_id": "docs", "path": "a/b.txt"}`. The JSON Schema is `crates/diavasi-adapter-object/schema/envelope.v1.json`. `crates/diavasi/examples/object_fetch.rs` decodes it, fetches with `If-Match` or a confined open, and NACKs `missing` or `version_mismatch`. `clients/notebook/work/object_envelope.py` is the same decision without a download.
