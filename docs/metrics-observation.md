# Runtime observations for embedders

Install an optional observer with
`TransferiaBuilder::with_metrics_observer(Arc<dyn MetricsObserver>)`.
The public import is `transferia::metrics::observation`; its owning crate is
`transferia-delivery-contracts`. Existing console statistics remain independent.

The observer receives facts, not named metrics. The embedder owns registration,
names, independently configurable overrides, units, label policy, aggregation,
histogram bounds, resource allocations, collection and export. Nothing in this
interface chooses an endpoint, credentials, wire protocol or deployment identity.
In particular, changing a metric name must not change what is measured.

## Callback and lifetime

`MetricsObserver::observe(&ObservationContext, Observation<'_>)` is synchronous.
It must do bounded work, no external I/O, and must not retain borrowed arrays,
user values or memory leases. Update bounded local state and export separately.
Callback errors are diagnostic only: they never advance, fail or retry delivery.
The dispatcher counts errors and logs at powers of two, without formatting user
data or connector errors. Observers must not panic.

The context identifies the delivery, resolved pipeline index, worker, partition
and attempt. A display name is not an identity. One configuration can resolve
several pipelines, and partitions are reused across snapshot/stream phases.
Phase lifetime spans retries. Every attempt, including a source-construction
failure, has a separate start/end. The observer can distinguish ordinary
completion, failure and cancellation. Old tasks are joined before attempt
identity changes. Preview discovery and preview middleware do not emit execution
events.

Borrowed `BatchView` exposes row count, exact namespace/table identity, schema
roles and system columns. Timestamp roles retain their original units. A present
zero is a real value; NULL/missing is different. No default event time is inserted.
Queue-message timestamps are available when the parser carries their system-column
metadata into its output. A parser configuration or SQL transformation that drops
that metadata leaves no per-row source timestamp for a sink observation; neither
read time nor an unrelated timestamp column is substituted.
Buffered writers retain only timestamp/operation metadata until their existing
buffered rows finish. They do not retain user columns or extend memory leases.

## Measurements

### Source

- PostgreSQL logical decoder bytes are the slot-query binary payload before
  filtering; item rows are counted after connector filtering. Protocol controls
  that are not represented as source rows are not invented.
- PostgreSQL snapshot bytes sum the raw non-null field payloads, excluding COPY
  framing. Decoded row facts precede middleware. This uses the existing raw field
  buffers, not the resulting Arrow arrays.
- Kafka byte observations count message values, excluding keys and headers.
  Raw-message parser item observations precede middleware and include its actual
  main and dead-letter output rows.
- Topic/PQv1 and database changefeed message bytes are observed after transport
  decoding, before parsing/filtering. MySQL replication reports selected row-event
  binlog sizes and materialized item rows separately; format, heartbeat and other
  protocol events are not substituted for row-event bytes.
- MySQL snapshots expose `SourceSnapshotRows { columns, rows }` immediately after
  native scanning, before value conversion. This lets the embedder apply a
  receiver-layout accounting policy without putting another language's object
  ABI into the engine. It must not be interpreted directly as byte size.
- Typed snapshot rows are not automatically interpreted as parser items.
  YTsaurus initializes its source item count with zero without incrementing it.
- Typed pre-middleware item observations are emitted by PostgreSQL, MySQL, YDB,
  ClickHouse, OpenSearch, Iceberg and S3 Parquet readers at their output boundary.
  These are neutral facts: an embedder must not increment publisher item metrics
  for a source whose metric contract does not count them (notably ClickHouse/S3
  snapshots), or invent a publisher registry for an unsupported producer.
- `SourceDecodedRows { batch, schema }` lends normalized native snapshot values
  for ClickHouse/YDB once per output batch, before middleware and generated routing
  columns. Source-specific native-value sizing belongs to the embedder.
- `SourceHandoffFinished` ends after the existing grouped source checkpoint succeeds.
  Its `PushElapsed` contains two independently selectable origins: buffered elapsed
  is actual middleware execution plus time after downstream dispatch acceptance;
  synchronous elapsed starts at individual logical write completion. Parsing and
  admission/reservation waits are excluded. An optional `DeliveryMeta::timing` cell
  is shared with the existing source ledger, with no timing map or control channel.
  Dispatch is stamped after obtaining its permit, immediately before sending.
- Only successful source pushes emit `SourceHandoffFinished`, always with
  `Outcome::Succeeded`. Failed writes, failed checkpoints and cancellation do not
  produce a successful observation. Marker-free sources (currently OpenSearch
  and Iceberg snapshots) have no connector checkpoint boundary and do not claim
  this timing. No checkpoint call is fabricated for them.
- `SourceWriteAcknowledged { elapsed }` is a distinct successful downstream-write
  fact after ledger/durability validation and before invoking the source checkpoint.
  It reads the same timing cell and context, without subtracting RPC time. It is
  emitted once per accepted entry, even if checkpoint persistence
  subsequently fails. An embedder selects this boundary only for producers whose
  push timing ends before position/GTID persistence; other producers retain the
  after-checkpoint `SourceHandoffFinished` contract.
- `SourceCommitEnqueued { elapsed }` identifies an actual local commit-request
  enqueue. PQv1 reads the shared timing attached to cloned validated markers and
  measures every marker at the same enqueue instant. Missing timing is diagnostic
  and emits `None`, never a replacement duration. Its existing server-ACK wait,
  cancellation and timeout remain the source durability barrier; the timeout
  deadline is captured before observation work. An embedder may select this
  milestone without substituting the later server-ACK handoff.

No Arrow allocation size is substituted for source protocol payload size or a
provider-specific raw-row size estimate. YTsaurus `EstimatedRawRows` is calculated
from the original source schema and values before synthetic routing columns are
added: fixed primitive widths, one nullable tag byte, String32 length prefixes
and non-null string/binary lengths. Float values use an eight-byte wire baseline,
including the single-precision source type. Date/time/interval values likewise
use the source protocol's eight-byte baseline. The fixed baseline is retained for
NULL values; variable content contributes only when present. This covers the
primitive types supported by the reader; unsupported source declarations emit a
diagnostic rather than another size unit. Network and node row-count statistics
remain distinct measurements.

S3 streaming GET/JSON reads publish no byte-size observation. Plain Parquet
`AsyncFileReader` range and suffix reads publish returned lengths, including
footer requests, overlaps and repeated ranges. Counting is per returned range,
not object size, transport coalescing size or Arrow output memory. The ordinary
whole-GET path is not counted as a range read; there is no fictional range metric
for a decompressed whole-file path. The current source does not implement an
externally compressed Parquet ReadAll mode.

### Sink

`SinkWriteFinished` surrounds an existing connector-owned logical write, excluding
outer middleware and actor queue residence, including that writer's retries. A
failed operation emits a failure fact, not successful rows or successful latency.
The observer must select outcomes before updating success metrics. A later source
checkpoint failure does not invalidate an already observed successful write.

Write boundaries are provider-specific:

| Writer | Observed operation |
| --- | --- |
| PostgreSQL, MySQL, YDB | Delivery write through transaction/write completion |
| Kafka, topic and PQv1 | Delivery serialization/send through write acknowledgements |
| Iceberg, YTsaurus | Buffered delivery write operation through its existing completion |
| ClickHouse | Original actor-accepted logical delivery through all its prepared INSERTs and retries |
| OpenSearch | Original delivery through every bulk chunk and its retries |
| S3 JSON | Original delivery at `Buffered` and `Uploaded` boundaries; the embedder selects one |
| S3 Parquet | Original delivery through all existing encoding/upload jobs (`Logical`) |

S3 JSON emits `Buffered` after the last message group is accepted, and `Uploaded`
only after all required actual uploads, before journal close. Original metadata
and the pre-journal tally belong to the existing delivery tracker entry. CLOSED
replay advances durability without an `Uploaded` observation. Partial write failure
cannot publish successful logical rows or histograms. The sole completion owner
stamps the timing cell before ordered acknowledgement; invalid/duplicate/poisoned
timing is diagnostic only, with no read-time or zero substitute. Source event order
is unchanged; metrics never select against a non-cancellation-safe source read.

ClickHouse retains only original logical timestamp/operation metadata while its
delivery is outstanding. One `SinkWriteFinished` contains those original logical
rows after every physical piece succeeds; a failed/cancelled operation emits only
its failed/cancelled logical scope. Acceptance starts inside the actor, excluding
its input queue, and includes the actor's internal buffering until write completion.
Per-INSERT attempts retain their existing busy counters but no longer emit a second
`SinkWriteFinished`, so histograms are not double counted. Collapse/expansion does
not replace original logical inputs or source times with physical records. The
separate table accepted-row counter counts original insert/update inputs only after
all their physical pieces succeed.

`SinkRowsAccepted` uses the provider's acceptance boundary, separately from source
acknowledgement and overall push success.
YTsaurus static writes publish accepted rows after the serial request, or after
each accepted distributed fragment **before** final distributed completion. A
later finalization failure does not retract accepted rows. This is not a generic
destination table cardinality probe.
Its `table` is the final destination YPath and `namespace` is `None`, including
when accepted writes currently target a unique-sort staging path. Source snapshot
estimate identity remains the original source identity and is not relabeled.

PostgreSQL publishes one accepted count per routed namespace/table only after its
writer-owned transaction commits. Append-only COPY counts are confirmed by the
server's COPY result. CDC counts collapsed logical survivors after all projected
operations succeed, not the original uncollapsed input or staging COPY again. These are accepted
operation counts, not SQL `RowsAffected` or net table growth: a successful DELETE
of a missing key or an `ON CONFLICT DO NOTHING` operation can still count. Existing
UPDATE/COPY row-count validation is unchanged. A failed write or failed COMMIT
discards all pending counts. Table identity is preserved without parsing literal
dots or inferring a schema from the connection's search path.
The source input identity is retained before any destination rewrite; the current
PostgreSQL configuration has no sink-local table rewrite. This does not reproduce
long-lived cross-Push transaction counters. PostgreSQL requests optional read-only
logical-event provenance from collapse and deduplicates origins across runs: one
key-moving update can produce two physical writes but contributes one survivor.
Same-key updates collapse to one; distinct events remain distinct even with equal
source versions. Insert-only inputs retain the producer's no-collapse count policy.
The provenance request does not change physical selection/projection and adds no
per-row metadata allocation to ordinary collapse callers.

Additional provider acceptance boundaries are explicit:

| Provider | Count and boundary | Identity |
| --- | --- | --- |
| MySQL | Original processed events, counted once after all projected writes succeed and published after the existing transaction commits; collapse/PK expansion does not change the count | Effective database and table; aliases are embedder policy |
| ClickHouse | Original insert/snapshot/update inputs, excluding deletes, after every prepared INSERT for that delivery/table succeeds | Resolved destination database/table |
| YDB | Actual encoded action/chunk rows after successful BulkUpsert/UPDATE/DELETE, including expanded operations | Destination table path, namespace absent |
| Kafka | Produced messages after every message in that serialized group is acknowledged; earlier successful groups survive later failure | Original group namespace/table |
| Topic/PQv1 | Actual payload messages per serialized group, only after all groups complete successfully | Original group namespace/table |
| S3 | One insert row after the existing row encoder/buffer accepts it, before rotation/upload | Original namespace/table; formatting belongs to the embedder |
| YTsaurus dynamic | Actual native chunk rows after successful write, including deletes | Resolved destination path, namespace absent |

`SerializedBatch.namespace` preserves group identity only; it does not change any
encoded message. Kafka does not reinterpret input row count as message count.
The current topic writers have no mirror mode. The MySQL sink has no long-lived
replay-prefix/refresh-state branch; none is implemented for telemetry. S3 upload,
close and already-closed-journal replay paths do not add accepted counts again;
actual buffer reconstruction still represents actual buffer writes. Dynamic
YTsaurus reports the path it actually resolves, without inventing a rotated mode.
OpenSearch and Iceberg do not emit `SinkRowsAccepted` for a nonexistent producer
metric contract.

An actual source dataset-admission barrier is represented separately as
`ObservedInput::DatasetAdmission`; it is not a row. Preparation failures preserve
the original source barrier and acknowledgement behavior. EOF, synchronization
and other controls absent from this engine are not synthesized.

### Middleware

`MiddlewareInitialized { kind }` reports each resolved middleware installed for
execution, before the first row, including an empty input. Embedders can register
optional counters idempotently across instances and retries. Preview and raw
configuration do not emit initialization. Scoped wrappers preserve classification.
Each actual filter execution reports `FilterFinished` with input rows, optional
output rows and outcome before downstream work. Dead-letter bypass and interactive
preview do not create production execution events.

`TransformationFinished { input_rows, output_rows, outcome }` reports the composed
result of one maximal adjacent transformer run. A filter ends a run, is observed
separately, and is not included in either transform count. Inapplicable transform
steps do not create a run by themselves. Compute a transform reduction once from
the original input and final known output. Thus 10 → 5 → 10 has zero net transform
drops. A failed runtime planning/execution result with no output remains `None`, not zero; failed
preparation creates no execution observation. Only a returned empty batch proves
zero output rows. Per-step filter reductions remain independent.

### Snapshot metadata and completion

Initial estimates are source-owned and must be frozen by the consumer; they are
not refreshed into a moving baseline. PostgreSQL exposes its prepared catalog/
sample estimate divided over the selected lanes. YTsaurus reads the actual node
row-count attribute for its table-owned source partition; internal distributed
read fragments are owned by that partition. Unknown metadata stays unavailable.
An estimate describes planning information, not proof of rows that will be read.
It never changes query coverage, splitting, scheduling or configuration.

Completed rows are source rows whose existing durability markers have been
acknowledged. PostgreSQL tracks acknowledged lane offsets independently of read
offsets. YTsaurus observes its existing cumulative row markers. The embedder owns
periodic/final estimate-minus-completion reporting and its numeric policy.

### Optional source memory statistics

`SourceMemoryKind::RetainedLog` is separate from `UnacknowledgedMessageValues`.
Topic and PQv1 count decoded message values, including buffered batches, excluding
keys, headers and buffer capacity. Parser consumption does not reduce this value.
Topic removes it at the existing successful source commit callback; PQv1 removes
it at successful local commit-request enqueue, before server ACK. Failed enqueue
does not remove bytes. Updates and publication share a telemetry-only lock, so an
older read sample cannot overwrite a newer zero. Arithmetic/poisoning or PQv1's
pre-decode discard mode emits unavailable (`None`) until attempt reset, never a
guessed zero or a delivery failure. Memory admission and protocol credit are unchanged.

An observer can request PostgreSQL retained-log polling by returning a validated
`SourceStatisticsConfig` from `source_statistics()`; the default is `None`.
This uses an additional connection, never the replication or lease connection.
Statistics errors do not fail the transfer. Timeouts discard the statistics
connection; shutdown cancels and joins its task. No connection/polling is started
without the opt-in. Null/unavailable slot metadata is not a measured zero.

## Process sampling

`transferia::metrics::process::ProcessSampler` is a blocking, neutral Linux procfs
collector. The caller supplies the actual nonzero clock-tick frequency. The first
CPU sample is the process lifetime average; subsequent samples use monotonic
deltas. CPU percent is per core (100 means one core), and RSS is bytes. Unsupported
platforms return `None`; malformed/unavailable Linux data returns an error.

Call the sampler from a blocking collector. Process sampling does not infer CPU
or memory allocations from host capacity or pipeline buffer limits. The embedder
supplies any actual resource allocations separately.

## Verification scope

Separate tests cover disabled/erroring observers, lifecycle retries/cancellation,
timestamp zero versus absence, process lifetime/delta sampling, middleware failure,
source write/checkpoint failure, accepted-to-checkpoint correlation, actual dataset
admission, row-size estimates, snapshot acknowledged progress, and an actual writer's
retry/success/failure callback placement. Instrumentation does not add a delivery
guarantee or claim wire/storage scenarios not exercised by connector tests.
