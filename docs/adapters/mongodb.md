# MongoDB adapter

The adapter reads one collection with `find`, in a declared order, and pushes documents through the existing buffer, ack, and checkpoint path. Resume is the committed logical cursor.

Decision: [ADR 0009](../adr/0009-mongodb-query-contract.md).

## Guarantee

A consumer that acks batches, and a process that restarts from the committed cursor, does not omit a document whose sort key is still at or ahead of that cursor, as long as the document's sort fields are not mutated out from under the cursor.

Delivery stays at-least-once. Unacked documents are read again after a crash. The data plane is unchanged: clients ack batch ids.

## Assumption

- The sort is a total order. Each sort field is non-null and matches its declared BSON type: `objectId`, `int32`, `int64`, `string`, `date`, `bool`, or `binData`. Direction is `asc` or `desc`.
- The sort starts with every field of a unique index, in key order, unless the operator sets `acknowledge_unsafe`. With a unique index on `{a: 1, b: 1}`, sorting by `a` alone is rejected. The built-in `_id_` index covers a sort that starts with `_id`.
- Producers insert new keys ahead of the cursor, or accept that keys behind the cursor are invisible.
- Omitting `order_by` means `_id` ascending.
- Omitting `fields` sends the whole document. `fields` is an inclusion list; sort fields are included with it.
- `filter` is a query object. `$where` and `$function` are rejected.
- When `user` is set, the sealed secret is the password. When `user` is omitted, the client does not authenticate. `tls` is `disable` or `require`.

## Connection

`config_json` names one server with `host` and `port` (default 27017), or a replica set, several `mongos` routers, or a DNS seed list with `uri`. Not both.

| Key | Rule |
| --- | --- |
| `host`, `port` | One server, connected to directly. |
| `uri` | `mongodb://a:27017,b:27017/?replicaSet=rs0` or `mongodb+srv://cluster0.example.net`. The driver discovers the topology and follows the primary. It must not hold a user or password; set `user` and put the password in the secret. Other options in the string (`replicaSet`, `readPreference`, `tlsCAFile`, ...) apply. |
| `database` | Required. The database that holds the collection. |
| `user`, `auth_source` | Optional. `auth_source` defaults to `admin`. |
| `tls` | `disable` or `require`. With `host`, omitted means `disable`. With `uri`, omitted leaves TLS to the string: on for `mongodb+srv://` and for `tls=true`. |

```json
{"uri": "mongodb+srv://cluster0.example.net/?retryWrites=false", "database": "app", "user": "diavasi"}
```

## Consumption modes (v0.14+)

See [ADR 0014](../adr/0014-consumption-contracts.md). Defaults and offered modes follow the adapter inventory in that ADR. `reconciled` remains unsupported in v0.15.

## Limitation

This is not a change stream.

- An insert whose key is behind the committed cursor never appears.
- Deleting a document that has not been committed removes it from later reads. A document already sitting in the in-memory buffer can still be delivered once; after a restart from the committed cursor it is gone.
- Updating fields that are not part of the sort does not redeliver a document the cursor has already passed.
- Updating a sort field so the new key falls behind the committed cursor drops the document. The contract tests assert that miss.
- There is no server-side cursor, no aggregation pipeline, and no tailable cursor. A crash resumes with a new `find`.
- `double`, `decimal128`, arrays, documents, and null are not sort keys.
- A millions-document scan is `#[ignore]`. CI covers a collection of tens of thousands of documents.
