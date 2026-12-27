# Feature guide

| Area | Local API | Behavior |
| --- | --- | --- |
| Ingestion | `connect`, `fromRows`, [`fromPartitions`](docs/pipelines.md#immutable-partitions), `jsonFiles`, `icebergChanges`, `deltaChanges` | Append-only arrays, checkpointed immutable partitions, JSON Lines files, Iceberg and Delta change feeds, custom cursors |
| Planning | `plan` | Dependency order, named flows, cycle detection, expectation metadata |
| Streaming | `streamingTable`, `createStreamingTable`, `appendFlow` | Independent offsets, multiple sources per target, bounded backfills, one-time flows |
| Aggregation | `aggregate` | Running totals and other single-record accumulators with durable stream positions |
| Batch | `materializedView`, `temporaryView` | Full-input refresh, typed multi-input callbacks, update-scoped intermediates |
| Quality | `expect` | Warn, drop, or fail with counts per rule and dataset |
| Change data capture | `autoCdc`, `autoCdcFromSnapshot` | Current state, version history, deletes, composite keys, late feed events, snapshot comparison |
| Recovery | `run`, `read`, `scan`, `history` | In-memory state or paged SQLite storage, range scans, atomic commits, concurrent writer detection, full refresh |
| Jobs | `runJob`, `fileArrivals` | Task graph, bounded concurrency, upstream results, retries, conditional execution, file arrival polling |
| SQL | `lakeflow-typescript/sql` | Parameterized embedded Spark SQL over named row sets |
| Iceberg | `lakeflow-typescript/iceberg` | Local v2 and v3 changelogs, snapshot bootstrap, keyed merges, full-table publication |
| Delta | `lakeflow-typescript/delta` | Versioned feed ingestion, keyed overwrite reconciliation, merges, full-table publication |
| Sharing | [`lakeflow-typescript/sharing`](docs/pipelines.md#follow-a-shared-delta-table) | Checkpointed Delta change feeds from an OpenSharing recipient |
| Delivery | `deliver` | Separate offsets per stream and destination, acknowledgement after each successful batch, replay after process exit |
| CLI | `lakeflow` | JSON plan, update, table contents and event history |

See the [pipeline guide](docs/pipelines.md) for behavior and examples.
