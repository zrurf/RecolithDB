# RecolithDB

**RecolithDB is a game-backend NoSQL database that treats documents as schema-defined fragments: reads load only what is needed, and writes commit with local ACID.**

RecolithDB targets latency-sensitive online game workloads such as player profiles, inventories, mail, guilds, and trading. Instead of opaque JSON documents, records are bound to explicit schemas and document fragments map onto co-partitioned buckets. A point read touches a bounded set of records, and a multi-fragment document write is one local transaction.

## Design Pillars

- **Schema-first.** Every bucket has a versioned record schema. There is no untyped document drift, and indexes are defined over field IDs.
- **Fragment-native reads.** A document is a virtual aggregate. Queries declare included fragments, so the engine never hydrates the whole document by default.
- **Local ACID writes.** Co-located fragments commit with one commit timestamp. Optimistic checks use `if_match`; there is no silent escalation to a distributed transaction.
- **Partition-local indexes.** Index keys are scoped by bucket and partition, support equality lookup, and stay consistent with record writes in the same transaction.
- **Pluggable storage.** The ordered transactional KV backend contract requires snapshots, atomic multi-key commits, write-write conflict detection, ordered scans, and crash recovery.
- **Explicit distribution.** Placement, affinity groups, and partition routing are modeled from the start. Cross-partition operations use explicit workflows rather than hidden 2PC.
- **Crash-safe metadata.** Catalog generations, schemas, placements, and index definitions persist atomically and are validated on load.

## Architecture

```mermaid
flowchart TB
    subgraph interfaces[Interfaces]
        server[recolithd server]
        client[Rust SDK]
        cli[recolith CLI]
    end

    subgraph execution[Execution]
        query[query: RQL, binding, planning]
        transaction[transaction: local tx, reservations]
        distributed[distributed: placement, routing]
    end

    subgraph data[Data Model]
        storage[storage: codec, keys, indexes]
        catalog[catalog: metadata, schemas]
        schema[schema: types, evolution]
        model[model: logical descriptors]
    end

    subgraph foundation[Foundation]
        backend[backend contract]
        backends[memory / rocksdb / fjall / redb]
        common[common: ids, bytes, time]
    end

    interfaces --> execution
    execution --> data
    data --> foundation
```

## Workspace

| Crate | Responsibility |
|---|---|
| `crates/common` | Typed identifiers, errors, URI, byte and time utilities |
| `crates/model` | Keyspace, collection, fragment, bucket, document key, record and index descriptors |
| `crates/schema` | Type system, record IDL, validation, and compatibility rules |
| `crates/catalog` | Metadata, schema registry, placements, index definitions, generations, persistence |
| `crates/backend` | Ordered transactional KV contract, snapshots, capabilities, key ranges |
| `crates/backend-memory` | In-memory snapshot backend with conflict detection |
| `crates/backend-fjall` | Fjall LSM backend with optimistic transactions and stable snapshots |
| `crates/backend-rocksdb`, `crates/backend-redb` | Additional persistent backend adapters (scaffolds) |
| `crates/backend-conformance` | Reusable black-box backend contract suite |
| `crates/storage` | Record framing and codec, key and index encoding, document assembly |
| `crates/transaction` | Local transactions, batch writes, unique reservations, commit clock |
| `crates/query` | RQL parser and binder, query IR, planning, indexed execution |
| `crates/distributed` | Membership, routing, replication, rebalancing, migration |
| `crates/protocol` | Fixed frame header, batch and compression codecs, Protobuf v1 messages |
| `crates/security` | Opaque HMAC tokens, role files, collection-scoped permissions |
| `crates/platform` | OS I/O integration, Unix sockets, named pipes, service hooks |
| `crates/server` | Composition root, in-process document service, and the `recolithd` binary |
| `crates/client` | Rust transport client with TLS, negotiation, and typed operations |
| `crates/cli` | `recolith` command-line client |
| `crates/testkit` | Fixtures, deterministic simulation, fault injection |

## Status

RecolithDB is in early single-node development. Implemented today:

- Ordered transactional KV contract, copy-on-write in-memory backend, fjall persistent adapter, and a reusable conformance suite.
- Schema types, record IDL parser, compatibility classification, and catalog schema registry.
- Catalog metadata, index definitions, bucket placement, generations, and atomic persistence.
- Schema-aware field codec, record framing, partition-scoped record and index keys, CRC32C checks.
- Lazy one/many fragment assembly, equality and range index pushdown including composite leading fields, same-fragment multi-index intersection, and range filters.
- Local transactions, multi-fragment commits with one timestamp, optimistic `if_match`, unique reservation workflow, persistent commit clock.
- RQL document-query subset: parser, catalog binder, document key encoding, planner, executor, single-document point reads, multi-document scans with primary-key ranges, fragment filters, limits, index pushdown, `ORDER BY`, cursor pagination, chunked streaming results, plan explanation, single-partition aggregation/grouping, and offline migration for oversized buckets.
- In-process document service: catalog-bound multi-fragment writes, document TTL and expiry filtering, atomic whole-document deletion with index and unique-claim cleanup, cardinality and partition validation, multi-fragment reads, and automatic index maintenance with sparse and unique indexes.
- Durable Saga workflows: `WF_START` / `WF_STATUS` / `WF_CANCEL` with synchronous or background execution, per-step timeouts, per-step idempotency, persisted state with crash recovery, compensation, atomic counter steps, and TCC-style unique reservations (`claim` / `confirm`) with write-path enforcement and expiry sweeps.
- Protocol frame layer: fixed 38-byte header, CRC32C, zstd/lz4 compression, BATCH codec, Protobuf v1 messages, and collection metadata lookup.
- TCP session layer: HELLO/WELCOME negotiation, bearer-token auth, compression selection, PING/PONG, BATCH dispatch, and structured errors.
- TLS 1.3 transport with rustls and typed Rust client handshake, authentication, document, query, explain, batch, collection-description, and topology-driven cluster-routing calls.
- Runnable `recolithd` process with TOML configuration, memory or fjall storage, optional catalog bootstrap, persisted catalog reload, runtime catalog creation, TLS, bearer auth, logging, graceful shutdown, and offline configuration validation.
- `recolith` CLI with `ping`, RQL `query`, `explain`, `aggregate`, `backup`, `describe`, schema-aware `doc get` / `doc put` / `doc delete`, direct `bucket get` / `bucket put` / `bucket delete` / `bucket scan`, runtime `catalog` creation, alteration, file apply, and drop commands, and local `token issue` / `token inspect` / `token verify`, including TLS, bearer auth, named keys and fields, and human-readable output.
- Protocol document, query, and admin operations: DOC_GET, idempotent DOC_PUT with document TTL and same-transaction deduplication, atomic DOC_DELETE, RQL QUERY execution, plan-only EXPLAIN, single-partition AGGREGATE, online BACKUP, and direct BUCKET_GET / BUCKET_PUT / BUCKET_DELETE / BUCKET_SCAN record operations.
- Process-exit crash recovery test and a full restart test covering catalog reload, commit-clock continuity, and persisted documents.
- Point read/write benchmark example for the fjall adapter.
- Batched commit-timestamp allocation, parallel document writes, and document plus concurrent multi-client benchmarks.
- Network robustness coverage: oversized, truncated, and corrupt frames, malformed batches, TLS rejection, and shutdown draining.
- Process-local server metrics for sessions, requests, errors, operation counts, and per-operation latency percentiles including deletes, explains, aggregates, and backups, logged periodically and at shutdown, with slow-operation logging.
- Bounded concurrent sessions with connection-limit overload rejection and rejection metrics.
- HMAC-SHA256 opaque tokens, role-based collection permissions, token expiry, local token inspection, verification, fingerprint display, revocation file management, and principal-scoped idempotency.
- Atomic catalog creation, alteration, and removal for keyspaces, schema versions, buckets, collections, indexes, placements, replica sets, and backend descriptors, with generation checks, purge controls, synchronous index backfill, schema switching, declarative record migration, persisted reload, leader-only write-path enforcement against a configured local backend, and a DESCRIBE_CLUSTER topology view backed by recolith-distributed.
- Offline logical backup and restore plus online snapshot backups with checksums, entry-count validation, bounded scan batches, a restricted output directory, and overwrite protection.

Not yet implemented:

- Benchmarks on the target hardware profile and compaction tuning.
- Additional persistent adapters (RocksDB, redb).
- Streaming flow control and broader CLI administration.
- Distributed placement, replication, and cross-partition workflows.

## Quick Start

Start the example server:

```text
cargo run -p recolith-server --bin recolithd -- --config examples/recolithd/recolith.toml
```

In another terminal:

```text
cargo run -p recolith-cli --bin recolith -- ping
cargo run -p recolith-cli --bin recolith -- describe player --keyspace game
cargo run -p recolith-cli --bin recolith -- doc put --collection player --keyspace game --key player_id=u64:1 --idempotency-key demo-1 --field profile.name=string:alex --field profile.level=u32:10
cargo run -p recolith-cli --bin recolith -- doc get --collection player --keyspace game --key player_id=u64:1 --fragment profile
cargo run -p recolith-cli --bin recolith -- doc delete --collection player --keyspace game --key player_id=u64:1
cargo run -p recolith-cli --bin recolith -- query "SELECT profile.name FROM player WHERE player_id = :id INCLUDE FRAGMENTS profile" --param id=u64:1
```

`doc delete` removes every fragment record, index entry, and unique claim for the document in one transaction. Deleting a missing document is idempotent and prints `deleted: false`; an existing document prints `deleted: true`.

Documents can carry a relative TTL in seconds:

```text
cargo run -p recolith-cli --bin recolith -- doc put --collection player --keyspace game --key player_id=u64:1 --idempotency-key demo-2 --ttl-seconds 3600 --field profile.name=string:alex --field profile.level=u32:10
```

The server converts `ttl_seconds` to an absolute expiry using its own clock. Omitting the field preserves an existing expiry; `0` clears it; a positive value replaces it. Expired documents are hidden from `DOC_GET`, `QUERY`, and `AGGREGATE` immediately. A background reaper deletes expired documents in bounded batches using the document deletion path; unique index claims remain held until the reaper removes the document. TTL is document-scoped; fragment-level TTL and raw-bucket TTL are not implemented.

```toml
[ttl]
sweep_interval_secs = 60
batch_size = 1000
```

Set `sweep_interval_secs = 0` to disable the reaper. Lazy expiry filtering still applies when the reaper is disabled.

## Workflows

Cross-partition and multi-step operations use explicit Saga workflows with bounded execution. `WF_START` submits a definition of up to 16 steps — `put_document`, `delete_document`, `increment_field` (atomic counter), and `claim_reservation` / `confirm_reservation` (TCC) — and by default runs it to a terminal state in the same request. Steps are persisted with per-step idempotency keys, so retries and crash recovery deduplicate; `recolithd` resumes interrupted workflows at startup.

`execution_mode` on the request selects synchronous or asynchronous execution; when absent, the server applies the configured `[workflow].execution` default. Asynchronous `WF_START` persists the workflow as `Pending`, returns immediately, and a background task runs the steps; clients poll `WF_STATUS` for the terminal state. A background execution is not batchable with others: each asynchronous submission owns exactly one runner task, and restart-time resume stays synchronous.

Each step is timed against `[workflow].step_timeout_ms` (default 5,000; `0` disables the timeout). The timeout is enforced at step boundaries — an in-progress step is never preempted, but a step that finishes after its budget is marked failed, immediately compensated when the step type allows it, and the workflow takes the normal failure path (compensate earlier steps or dead-letter). Compensation steps are timed the same way.

Failure compensates succeeded steps in reverse: document writes are deleted, counter increments are reversed, and claims are released. If a succeeded step is not compensable (such as `delete_document` or `confirm_reservation`), the workflow moves to a `Failed` dead-letter state instead. `WF_STATUS` reports the state and per-step results; `WF_CANCEL` compensates a running workflow.

Globally unique fields are schema-marked with the `unique` keyword (only comparable scalars). Direct writes that add or change a unique value require a `Reserved` or `Committed` reservation owned by the document, and `DOC_DELETE` releases the reservation. The reaper's sweep also deletes expired reservations. `WF_START` requires `write` permission on every touched collection; workflow opcodes are not allowed inside `BATCH`.

```rust
// Rust SDK
client.start_workflow(&WorkflowStartRequest { meta: None, id: "trade-1".into(), definition: Some(definition) }).await?;
```

Failed workflows move to a dead-letter state and stay queryable. Operators resolve them with `WF_RESOLVE`: `retry` clears the error and continues from the failed step (already-committed steps are not reapplied), while `abandon` compensates anything still compensable and archives the workflow as `Abandoned`. `WF_LIST` returns workflow summaries ordered by identifier and requires `admin` on `*/*`.

```text
cargo run -p recolith-cli --bin recolith -- workflow status trade-1
cargo run -p recolith-cli --bin recolith -- workflow list --limit 100
cargo run -p recolith-cli --bin recolith -- workflow resolve trade-1 --action retry
cargo run -p recolith-cli --bin recolith -- workflow cancel trade-1
```

A background reconciler repairs orphaned reservations: expired claims whose owner document already holds the reserved value are confirmed, while reservations whose owner document is missing or no longer holds the value are released.

The example configuration and catalog are under [`examples/recolithd`](examples/recolithd). The bootstrap catalog is applied only when persistent metadata is empty; later starts reuse the stored catalog.

## Direct Bucket Record Operations

`BUCKET_GET` (`0x0090`), `BUCKET_PUT` (`0x0091`), `BUCKET_DELETE` (`0x0092`), and `BUCKET_SCAN` (`0x0093`) address one record directly by `(bucket, partition, fragment, document key, subkey)`. They negotiate the `BUCKET_OPS` feature bit and are authorized through the owning collection, falling back to the bucket name for standalone buckets: `read` for `BUCKET_GET` and `BUCKET_SCAN`, `write` for `BUCKET_PUT` and `BUCKET_DELETE`.

The bucket policy gates direct writes. `strict` buckets reject `BUCKET_PUT` and `BUCKET_DELETE` while still allowing reads; `managed` buckets validate fields against the bound schema, maintain local indexes, and enforce unique reservations when collection-owned; `raw` buckets skip required-field validation, index maintenance, and unique enforcement, and their records decode leniently on read. Cardinality rules match the document API for collection-owned fragments — `one` requires an empty subkey and `many` requires one — while standalone buckets accept any fragment identifier and subkey. `BUCKET_PUT` supports optimistic `if_match` against the record's commit timestamp.

Requests can address a bucket by identifier or by name: when `bucket_id` is zero, the server resolves `bucket_name` (optionally narrowed to a keyspace) and reports unknown or ambiguous names as `NOT_FOUND`; responses echo the resolved identifier. `BUCKET_SCAN` reads one partition in storage-key order with an optional `fragment_id` filter, a `start_after` cursor carrying the raw record key of the previous page's last record, and a limit capped at 10,000; there is no snapshot isolation across pages. TTL expiry is document-scoped: direct bucket reads return expired records, and direct writes never set or clear TTL metadata.

The `recolith` CLI exposes `bucket get` / `bucket put` / `bucket delete` / `bucket scan`, accepting numeric identifiers or names, hexadecimal or UTF-8 keys, typed `field_id=type:value` field flags, `--if-match` for optimistic writes, and hex `start-after` cursors:

```text
cargo run -p recolith-cli --bin recolith -- bucket put --keyspace game --bucket scratch --partition 1 --fragment 9 --key k1 --field 1=string:hello
cargo run -p recolith-cli --bin recolith -- bucket get --keyspace game --bucket scratch --fragment 9 --key k1
cargo run -p recolith-cli --bin recolith -- bucket scan --bucket 2 --partition 1 --limit 50
cargo run -p recolith-cli --bin recolith -- bucket delete --keyspace game --bucket scratch --fragment 9 --key k1
```

## Backup and Restore

Online backups write through a configured directory and a consistent backend snapshot:

```toml
[backup]
directory = "backups"
```

```text
cargo run -p recolith-cli --bin recolith -- --token "$RECOLITH_TOKEN" backup game-2026-11-11.backup
```

The server creates the directory at startup when it is missing. `BACKUP` requires global admin permission on `*/*`, rejects path separators and existing files, and does not block reads or writes while the snapshot is written. The resulting file uses the same format as offline backups and can be checked with the offline tool.

`[backup].auto_interval_secs` schedules automatic backups under the same locks (default `0`, disabled); files are named `auto-<unix-micros>` and `[backup].auto_keep` (default `5`) prunes the oldest ones. Manual backups and unrelated files in the directory are never pruned.

Offline backup and restore still require the server to be stopped:

```text
cargo run -p recolith-server --bin recolith-backup -- backup --data-dir examples/recolithd/data --output game.backup
cargo run -p recolith-server --bin recolith-backup -- verify --input game.backup
cargo run -p recolith-server --bin recolith-backup -- restore --data-dir restored-data --input game.backup
```

Restore requires an empty target directory. Switch the server data path to the restored directory after verifying it. Online restore and backup streaming to clients are not implemented.

## Observability

Per-operation counters and latency percentiles cover `DOC_GET`, `DOC_PUT`, `DOC_DELETE`, `QUERY`, `EXPLAIN`, `AGGREGATE`, `BACKUP`, and `DESCRIBE_COLLECTION`, plus per-operation histograms for direct bucket record operations (`BUCKET_GET`, `BUCKET_PUT`, `BUCKET_DELETE`, `BUCKET_SCAN`) with a combined request counter. The server logs a metrics summary periodically and at shutdown. TTL sweeps, expired documents, and reaper errors are counted separately.

Slow operations can be logged with a threshold:

```toml
[observability]
slow_query_threshold_ms = 200
```

`DOC_GET`, `DOC_PUT`, `DOC_DELETE`, `QUERY`, `EXPLAIN`, `AGGREGATE`, and `BACKUP` requests that take at least the threshold emit a `slow operation` warning with the operation name, request ID, duration, status, collection, partition, and the request `trace_id` when provided. Parameter values, RQL text, and document contents are never logged. Set `slow_query_threshold_ms = 0` to disable the log.

## Authentication

Authentication is disabled by default for loopback development. To enable token authentication, generate a secret and uncomment the `[auth]` section in the example configuration:

```text
openssl rand -hex 32 > examples/recolithd/secret.hex
```

```toml
[auth]
secret_file = "secret.hex"
roles_file = "roles.toml"
revoked_tokens_file = "revoked.toml"
```

Revocation is optional. Add a token fingerprint to the revocation file:

```text
cargo run -p recolith-cli --bin recolith -- token revoke --token-file token.txt --revoked-file examples/recolithd/revoked.toml
```

The file is created when missing and duplicate fingerprints are ignored. Use `token hash` to print a fingerprint without modifying the file. `token inspect` and `token verify` also print the fingerprint.

```toml
hashes = [
  "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
]
```

Revocation is checked at handshake and on every request, so an active session stops working after its token is revoked. The roles and revocation files are reloaded when they change; role changes apply to new sessions.

Issue a token locally:

```text
cargo run -p recolith-cli --bin recolith -- token issue --secret-file examples/recolithd/secret.hex --subject admin --role admin --ttl 3600
```

Inspect claims or verify a token signature locally, without contacting a server:

```text
cargo run -p recolith-cli --bin recolith -- token inspect --token-file token.txt
cargo run -p recolith-cli --bin recolith -- token verify --secret-file examples/recolithd/secret.hex --token-file token.txt
```

`token inspect` decodes claims without checking the signature and is intended for diagnostics. `token verify` checks the signature and expiry; pass `--previous-secret-file` while rotating secrets.

Then pass the token to commands:

```text
cargo run -p recolith-cli --bin recolith -- --token "$RECOLITH_TOKEN" ping
```

Roles grant `read`, `write`, `describe`, or `admin` actions over keyspace/collection scopes. Role changes apply after restart. `DOC_GET`, `QUERY`, `EXPLAIN`, and `AGGREGATE` require `read`; `DOC_PUT` and `DOC_DELETE` require `write`; `DESCRIBE_COLLECTION` requires `describe`. The example `roles.toml` includes `admin`, `game-reader`, and `game-writer` roles. Catalog changes (`CATALOG_APPLY`, `CATALOG_DROP`, `CATALOG_ALTER`) require `admin` on every affected scope; schema registration requires global admin on `*/*`. Online `BACKUP` requires global admin on `*/*`.

## Queries

A query whose document key fields are all bound by equality is a point read. Other queries scan the selected collection:

```text
cargo run -p recolith-cli --bin recolith -- query "SELECT profile.name FROM player WHERE profile.level >= 10 INCLUDE FRAGMENTS profile" --limit 100
cargo run -p recolith-cli --bin recolith -- query "SELECT profile.name FROM player WHERE player_id >= 2 AND profile.name = 'alex' INCLUDE FRAGMENTS profile"
```

Scans prefer an indexable predicate on any selected fragment, whether `one` or `many`; otherwise they scan the fragment bucket and post-filter. Primary-key ranges are evaluated after candidate enumeration. `LIMIT` caps returned documents, and results are ordered by document key unless `ORDER BY` is present. A scan considers at most 10,000 candidate documents.

`ORDER BY` sorts by one fragment field and accepts `ASC` (default) or `DESC`:

```text
cargo run -p recolith-cli --bin recolith -- query "SELECT profile.name FROM player WHERE profile.level >= 10 INCLUDE FRAGMENTS profile ORDER BY profile.level DESC LIMIT 100"
```

The ordered field must be a sortable scalar (boolean, integer, string, bytes, timestamp, duration, or enum) in an included fragment; key fields, floats, lists, maps, and nested records are rejected. For `many` fragments the minimum value in the document is used. Documents missing the field sort last in both directions, and document keys break ties in the same direction. When the ordered fragment is the only selected fragment, has `one` cardinality, requires the field in every schema version, and has a matching single-field leading index, the scan reads that index in the requested direction. Other ordered scans use the same 10,000-candidate bound and an in-memory sort; predicate indexes still narrow candidates in both cases.

Paginated queries print an opaque `next_cursor` when more documents match. Pass it back with `--cursor`:

```text
cargo run -p recolith-cli --bin recolith -- query "SELECT profile.name FROM player WHERE profile.level >= 10 INCLUDE FRAGMENTS profile" --limit 100
cargo run -p recolith-cli --bin recolith -- query "SELECT profile.name FROM player WHERE profile.level >= 10 INCLUDE FRAGMENTS profile" --limit 100 --cursor 52434c43...
```

Cursors bind the query shape and catalog generation. Ordered cursors also carry the last ordering value and document key. Reusing a cursor with a different query returns `INVALID_REQUEST`; catalog changes return `STALE_CATALOG`. Each page uses a fresh snapshot, so concurrent writes may appear between pages. Cursors are opaque and versioned, so a server upgrade may reject cursors issued by an older binary.

Large result sets can be streamed in chunks:

```text
cargo run -p recolith-cli --bin recolith -- query "SELECT profile.name FROM player WHERE profile.level >= 10 INCLUDE FRAGMENTS profile" --stream --chunk-size 100 --limit 1000
```

Streaming uses `QUERY_STREAM` with `QUERY_CHUNK` responses and a final-chunk marker. Each chunk uses a fresh snapshot; client-side flow control is not implemented.

Inspect a plan without reading documents:

```text
cargo run -p recolith-cli --bin recolith -- explain "SELECT profile.name FROM player WHERE profile.level >= 10 INCLUDE FRAGMENTS profile ORDER BY profile.level DESC"
```

`EXPLAIN` performs parsing, binding, authorization, and planning only. The structured response reports the catalog generation, collection, partition, selected fragments, projections, filters, key filters, candidate drives with their indexes, ordering source, and the candidate limit. It does not execute the query or return document counts and timings; `EXPLAIN ANALYZE` is not implemented.

Aggregate queries run on one explicit partition:

```text
cargo run -p recolith-cli --bin recolith -- aggregate "SELECT COUNT(*), SUM(profile.level), AVG(profile.level) FROM player WHERE profile.level >= 10 INCLUDE FRAGMENTS profile"
cargo run -p recolith-cli --bin recolith -- aggregate "SELECT COUNT(*) FROM player WHERE profile.level >= 10 INCLUDE FRAGMENTS profile GROUP BY profile.level" --limit 100
```

`COUNT(*)` counts matching documents. `SUM`, `MIN`, `MAX`, and `AVG` read every record of the referenced fragment, so a `many` fragment aggregates all its records. `SUM` returns `i64` for signed fields, `u64` for unsigned fields, and `f64` for floats; `AVG` returns `f64`; empty aggregate sets return null. `GROUP BY` accepts one included, non-float fragment field, uses the minimum value for `many` fragments, and sorts groups by key with the missing-value group last. `LIMIT` bounds groups; the response reports whether groups were truncated. A query creates at most 10,000 groups and examines the same 10,000-candidate scan bound as other queries; aggregate cursors and scatter execution are not implemented.

## Catalog Changes

Without a bootstrap file, the server starts with an empty catalog. A complete catalog definition file can be applied atomically:

```text
cargo run -p recolith-cli --bin recolith -- catalog apply --file examples/recolithd/catalog.toml
```

The file uses the same format as `catalog.bootstrap`. Every object is validated before anything is persisted; identical objects are idempotent and conflicting definitions return `CONFLICT`.

Individual objects can also be created at runtime:

```text
cargo run -p recolith-cli --bin recolith -- catalog create-keyspace --id 1 --name game
cargo run -p recolith-cli --bin recolith -- catalog register-schema --id 1 --version 1 --idl-file profile.idl
cargo run -p recolith-cli --bin recolith -- catalog create-bucket --id 1 --keyspace-id 1 --name player_profile --partitions 16 --schema-id 1 --schema-version 1
cargo run -p recolith-cli --bin recolith -- catalog create-collection --id 1 --keyspace-id 1 --name player --key player_id:u64 --fragment 1:profile:1:one
cargo run -p recolith-cli --bin recolith -- catalog create-index --bucket-id 1 --id 1 --name by-level --kind range --field 2
```

Identifiers are assigned by the client. Each command sends one `CATALOG_APPLY` request, which is validated and persisted atomically. Reapplying an identical definition succeeds without changing the catalog; conflicting definitions return `CONFLICT`. Pass `--catalog-generation N` to reject the change when the server has moved past generation `N`.

New indexes backfill existing records in the same transaction that persists the catalog. Backfill is limited to 100,000 records or 64 MiB; larger buckets return `FAILED_PRECONDITION`.

Catalog objects are removed with `catalog drop-*`:

```text
cargo run -p recolith-cli --bin recolith -- catalog drop-index --bucket-id 1 --index-id 1 --purge
cargo run -p recolith-cli --bin recolith -- catalog drop-collection --id 1 --purge
cargo run -p recolith-cli --bin recolith -- catalog drop-bucket --id 1 --purge
cargo run -p recolith-cli --bin recolith -- catalog drop-keyspace --id 1 --purge
```

Non-empty targets require `--purge`; without it they return `FAILED_PRECONDITION`. Purge deletes records and index entries in bounded batches before the catalog snapshot is committed. A crash during purge leaves the object visible, so the drop can be retried. Dropping a collection or keyspace is rejected while its buckets are shared with another collection. Keyspace drops cascade their collections, buckets, indexes, and placements; schemas remain because they are shared.

Buckets can switch to a registered schema version:

```text
cargo run -p recolith-cli --bin recolith -- catalog alter-bucket-schema --bucket-id 1 --schema-version 2
```

Compatible changes keep existing records readable through their own schema version; new writes use the bucket's current version. Incompatible changes require a migration:

```text
cargo run -p recolith-cli --bin recolith -- catalog alter-bucket-schema --bucket-id 1 --schema-version 3 --default 3=string:migrated
```

Mappings use `--mapping to=from`, `--convert to=from:conversion` (`i32-i64`, `u32-u64`, `u32-i64`), and `--default to=type:value`. Defaults apply only when the target field has no value. Unmapped old fields are dropped. Migration rewrites bucket records, updates indexes, and commits the new catalog in one transaction, bounded to 100,000 records or 64 MiB.

Indexes can be redefined in place; old entries are removed and the new definition is backfilled atomically:

```text
cargo run -p recolith-cli --bin recolith -- catalog alter-index --bucket-id 1 --index-id 1 --name by-name --kind equality --field 1
```

### Bucket Placements

Catalog definitions and `CATALOG_APPLY` can carry placement entries that assign a bucket to a backend with an affinity group; the placement always covers the bucket's full partition range:

```toml
[[placements]]
bucket_id = 1
backend_id = 3
affinity_group = "us-east"
```

Applying the identical placement again is a no-op, a different backend for the same bucket returns `CONFLICT`, and a placement for an unknown bucket is rejected. Keyspace drops cascade placements.

Definitions and `CATALOG_APPLY` can also carry replica sets that assign a bucket to a set of backends with one `leader` and any number of `follower` members:

```toml
[[replicas]]
bucket_id = 2
affinity_group = "us-west"

[[replicas.members]]
backend_id = 5
role = "leader"

[[replicas.members]]
backend_id = 6
role = "follower"
```

Leadership rotates through `catalog rotate-leader --bucket-id N --backend-id M` (`CATALOG_ALTER`): the promoted backend must already be a follower of the set; the previous leader demotes, generation advances, and write enforcement follows automatically. Validation requires the bucket to exist, at least one member, exactly one leader, and distinct backends that are registered as catalog-level backend descriptors. Backends are declared in the same definition with `[[backends]]` (identifier, name, advertised `host:port` address), enter through `CATALOG_APPLY` with global admin authorization, persist across restarts, and are never dropped by keyspace or bucket removal. A replica set and a single-backend placement are mutually exclusive for the same bucket; identical reapplication is a no-op and a different membership returns `CONFLICT`. Keyspace drops cascade replica sets.

`DESCRIBE_CLUSTER` (`0x0095`, `CLUSTER_TOPOLOGY` feature bit, admin on `*/*`) returns the catalog generation, the server's local backend identifier, every registered backend, per-bucket serving views — leader, followers, unplaced flag, and whether the local backend accepts writes — and the reported follower replication cursors. The view is derived by `recolith-distributed`'s `ClusterTopology` from one catalog snapshot; the `recolith` CLI prints it with `cluster`.

The Rust client adds `ClusterClient`: it discovers the cluster through one seed endpoint (which needs `admin` on `*/*` for `DESCRIBE_CLUSTER`), keeps a connection per registered backend, and routes operations to the backend that serves writes for the target. Bucket operations route by identifier or keyspace-qualified name; document operations resolve the collection's fragments and route when all constrained fragments share one leader, returning an error that names explicit workflows otherwise; unplaced buckets route to the local backend. `refresh_topology` re-reads the view and reconnects new or vanished backends.

Read preference controls where bucket reads route: `LeaderOnly` (default) reads the most recent committed data, while `FollowersAllowed` routes to a connected follower that serves replicated data and may lag the leader. Writes always route to the leader. With `[replication].max_read_staleness_ms` a follower bounds how far behind it may serve reads: the worker confirms freshness on every fetch that reaches the source head, and reads return `READ_STALE` (status `22`) once the last confirmation ages past the bound. The bound applies only to nodes actually polling a source, so leaders and standalone servers are never blocked, and it frees `FollowersAllowed` routing to stay enabled through normal replication lag. On the client side, `ClusterClient` follower reads that come back `READ_STALE` retry once against the leader and skip that follower for a short routing window, so hot reads do not pay the fallback round trip on every request while the follower catches up.

Every committed write appends a logical replication log entry — put or delete with the record key, payload, schema version, TTL, and collection — into the same transaction as the data, ordered by commit timestamp and sequence. Catalog changes append a whole catalog snapshot entry, so schema and topology edits propagate with data. `REPLICATE_FETCH` (`0x0096`, `REPLICATION` feature bit, admin on `*/*`) streams entries after a `(commit_ts, sequence)` cursor; `recolith-client` exposes `replication_fetch`.

Fetch responses carry the source's newest log position; the follower records both positions in its metrics so replication lag is visible as the distance between them. Followers report their applied cursor with `REPLICATE_REPORT` (`0x0097`); the leader prunes log entries below the minimum reported cursor, so retained data covers every reporting follower, and persists the compaction point so a restart resumes pruning without waiting for reports. Fetches below the compaction point return `MISSED_DATA` (status `20`) rather than silently skipping data, and the follower worker answers them by re-seeding. Seeding streams the source's full data as replication entries — the first page also carries the source's catalog snapshot and its current leader leases — so a follower converges on metadata, leader identity, and lease validity together; an interrupted seed leaves the cursor untouched and retries from scratch, since seed applies are idempotent.

Failover is automated by the leader lease protocol. The leader commits a lease record and its replication entry (a lease-flagged `ReplicationEntry`) for each led bucket every `lease_interval_secs` (default `5`) with a `lease_ttl_secs` (default `15`) expiry, so followers install the lease from the log instead of reading a record that only exists on the leader's backend. Followers run monitors on the same interval: an expired lease with `[replication].auto_promote` enabled promotes the follower through `CatalogAlter::ReplicaLeader`, whose atomic first-writer-wins rotation means only one follower can win. The lease entry also carries the leader's view of every follower's applied cursor, and leader completeness restricts promotion: a candidate whose own view entry trails another follower defers to the more up-to-date one, while a candidate the leader never observed compares its live cursor so a follower that seeded or caught up can still win. Before rotating, the candidate also runs a live vote round — it queries the other followers' applied cursors with `REPLICATE_CURSOR` (`0x0098`, admin on `*/*`) and defers when one holds a newer position. The heartbeat view goes stale the moment it is written, so this live comparison closes the window of writes committed after the leader's last heartbeat; unreachable followers cannot be compared and are skipped, reconciled later by first-writer-wins and the probe flow.

Write durability has the same policy choice. By default the leader acknowledges after the local commit. With `[replication].require_write_quorum` enabled, a replica leader acknowledges a user write only once a majority of the replica set has applied it — followers acknowledge through their reported cursors, so the wait resolves on the next poll after the entries reach them, adding roughly one poll interval to write latency. A majority that does not acknowledge within `[replication].write_quorum_timeout_ms` (default `2000`) fails the write with `QUORUM_TIMEOUT` (status `23`); the local write already committed and is idempotent, so clients retry with the same key. Pull mode bounds quorum throughput to clients / poll interval — pair it with a small poll interval or use push mode, which measured 23,385 ops/s with a 2 ms write tail at 16 clients against 44,239 ops/s single-node. The acknowledgment also wakes waiting writes directly through the cursor map's condition variable, so release latency is one round trip with no polling. Together with leader completeness this is the pull-based equivalent of majority-committed writes: acknowledged writes survive any promotion. After promotion the new leader serves writes from its replicated data and appends its own lease entries; the demoted leader rejects writes under the placement rules until it re-syncs its catalog. Self-healing closes that window: the demoted leader's worker probes the configured `seeds` every ten poll ticks for a newer catalog generation and adopts the newer snapshot, which turns it back into a follower of the promoted leader — the partitioned side converges on its own, and a seed whose generation is not newer is discarded untouched. Operators can still rotate explicitly with `catalog rotate-leader`.

The server process is configured with `[placement].local_backend_id` (default `0`). Write paths — `DOC_PUT`, `DOC_DELETE`, counter increments, and `BUCKET_PUT` / `BUCKET_DELETE` — resolve each target bucket's replica set or placement and reject the operation with `FAILED_PRECONDITION` when the bucket is not served by the local backend: replica-set buckets accept writes only from the leader, placement buckets only from the placed backend; unplaced buckets are always writable, and multi-fragment writes are rejected as a whole when any target bucket is remote (such operations need explicit workflows once distribution exists). Reads, the TTL reaper, index backfill, and migration rewrites are not placement-checked so the node can always repair its local data.

`[replication]` turns a process into a follower: `leader` names the primary endpoint, `seeds` lists additional endpoints tried when the resolved leader is unreachable, `mode` selects the delivery model (`pull`, the default, or `push`), and `poll_interval_ms` (default `500`) sets the base cadence. In `pull` mode followers fetch on their poll interval; in `push` mode the leader sends every committed batch to each follower as it commits (`REPLICATE_PUSH`, `0x0099`) and the follower's applied cursor returns in the acknowledgment, which doubles as its cursor report — write-quorum acknowledgment latency drops from one poll interval to one round trip. The follower still seeds once at startup (and when the source changes), re-reports its cursor whenever the catalog generation changes so a new leader learns it, and keeps the self-healing probe. The worker resolves the current leader from its local catalog first — the unique replica leader's advertised address — and falls back to the configured endpoints; a node whose catalog says it leads stops polling, and polling from a new source always re-seeds because the new source's log may not cover the cursor. The worker fetches batches through the client protocol, applies them bypassing placement and policy gates (maintaining managed-bucket indexes and TTL metadata), skips entries whose bucket or schema is unknown locally, and persists a `(commit_ts, sequence)` cursor plus the source's backend identifier so restarts resume incrementally instead of re-seeding. It also advances the local commit clock to the source's reported head, so a promoted follower allocates commit timestamps no other node has used. After every batch it reports the cursor with `REPLICATE_REPORT` so the leader can compact. Failures back off exponentially from the base interval up to 60 seconds and reset on success; `replication_applied` / `replication_errors` metrics plus the leader-versus-follower log positions make lag visible. Followers serve replicated reads immediately; follower-side user writes stay rejected by the placement rules.

Write availability under partitions is a policy choice. By default a leader stays writable while isolated. With `[replication].require_lease_quorum` enabled, a replica leader accepts user-facing writes only while a majority of the replica set has applied its latest-but-one lease entry: followers acknowledge through their reported cursors, the previous entry gives them a full heartbeat interval to catch up, and a leader below majority rejects writes with `LEASE_LOST` (status `21`) instead of diverging from its followers. Single-member replica sets pass quorum on their own acknowledgment, and the TTL reaper and other internal repairs stay quorum-free because they only touch local state. This narrows the split-brain window to majority failure; full partition tolerance needs consensus.

Push followers also self-heal through total stagnation: when neither the catalog generation nor the cursor moves across three consecutive fallback cycles, the follower re-seeds from the first reachable candidate — the seed adopts that candidate's catalog and full data, so a follower stuck on a stale catalog converges regardless of the cause. Any progress resets the stall counter.

## Offline Migration

Buckets beyond the online 100,000-record / 64 MiB migration limit can be migrated while the server is stopped:

```text
cargo run -p recolith-server --bin recolith-migrate -- --data-dir examples/recolithd/data --bucket-id 1 --schema-version 3 --default 3=string:migrated --batch-size 1000
```

Mappings use the same forms as `catalog alter-bucket-schema`: `--mapping to=from`, `--convert to=from:conversion`, and `--default to=type:value`. The tool writes a maintenance marker; `recolithd` refuses to start until the migration completes. Batches are transactional and resumable, and re-running skips records already on the target schema version. The catalog version is updated only after the whole bucket is scanned.

## Build

Requires Rust 1.90 or newer (edition 2024). Building the protocol crate requires `protoc`.

```text
cargo build --workspace
cargo test --workspace --all-targets
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
```

Validate a server configuration and its referenced files without starting the server:

```text
cargo run -p recolith-server --bin recolithd -- --config examples/recolithd/recolith.toml --check-config
```

## Benchmarks

```text
cargo run --release -p recolith-backend-fjall --example point_bench
cargo run --release -p recolith-server --example document_bench
cargo run --release -p recolith-client --example server_bench
cargo run --release -p recolith-client --example soak
```

The server benchmark supports `BENCH_CLIENTS`, `BENCH_WRITES`, `BENCH_READS`, `BENCH_QUERIES`, `BENCH_RUNS`, and `BENCH_WARMUP`. The soak benchmark supports `SOAK_SECONDS` and `SOAK_CLIENTS`.

Generate API documentation with `cargo doc --workspace --no-deps --open`.

Tests live under each crate's `tests/` directory and use the public API; `src/` contains no test modules.

## License

Apache License 2.0. See [LICENSE](LICENSE).
