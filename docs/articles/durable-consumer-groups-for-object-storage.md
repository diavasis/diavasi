# Durable consumer groups for object storage, without copying the objects

A consumer group is a cursor, a lease, and an ack. None of those require the broker to hold the bytes. For a row in Postgres the payload is small enough that copying it is the simple choice. For an object in a bucket, copying it makes the server a second copy of the bucket and puts every byte on the path between the list and the worker that actually needs it.

The 0.16 object source lists keys, or reads a manifest, and delivers a reference: which bucket, which key, which version or ETag. The worker downloads the object with `If-Match` or a version id, does its own durable write, and only then acks. If the object is gone, or the validator does not match, the worker NACKs `missing` or `version_mismatch`. The server quarantines that identity. It does not quietly fetch a newer version and call it the same record.

Two races fall out of that split.

The list-then-GET race. The server listed `docs/a.txt` at ETag `v1`. Before the worker's GET, a writer replaced the object. A conditional GET fails. That failure is the point: the reference named `v1`, and `v1` is no longer there. The group records the NACK against the identity it assigned. An unconditional GET would have processed `v2` and acked it as if it were `v1`.

The overwrite behind the cursor. List mode resumes at the last key, in byte order. If `b` is already past and someone writes a new `a`, the forward scan will not return to `a`. That is an omission, and the status of a list-mode group should be read that way. `relist` exists for the case where the omission matters: each epoch lists the whole prefix, and a new ETag or version id is a new identity in the ledger, even when the key sorts behind the cursor. The ledger then holds every identity under the prefix, which is why a reconciled object group is a choice about completeness, not a faster list.

Key order is not arrival order. A monotonic group on a bucket is the operator saying the producer writes keys in order. The server reports that provenance as operator-asserted. It does not look at the listing and decide the claim is true.

Files follow the same shape. The server walks a directory the operator rooted, confined by a directory file descriptor rather than by checking that a path string starts with the root. The envelope names a `root_id` and a relative path. The worker opens that path the same way. A sealed manifest pins a digest, so a file replaced under the cursor is a version mismatch, not a silent new body.
