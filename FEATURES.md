# Feature guide

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Guide](GUIDE.md)

| Area | Local API | Behavior |
| --- | --- | --- |
| [Managed publication](docs/recovery.md) | `publication`, `deltaDestination`, `icebergDestination` | Resume pending receipts, check each snapshot, diagnose differences and preview repairs |
| [Coordination](docs/checkpoints.md) | `openWriter`, `FoundationDBStore`, `SqliteStore` | Epochs, compare-and-swap, durable offsets and sink receipts |
| [Correctness checks](docs/testing.md) | `simulateCheckpoints`, `stressCheckpoints`, `checkRegister`, `checkDeliveries` | Seeded faults, real worker histories and bounded consistency checks |
| [Independent modules](README.md#modules) | `branch`, `pilot`, `diff`, `types`, `search`, `replay` | Review changes, plan maintenance, compare rows, preserve exact values, combine rankings and replay failures |
| Ingestion | `connect`, `fromRows`, [`fromPartitions`](docs/pipelines.md#immutable-partitions), `jsonFiles`, `icebergChanges`, `deltaChanges`, `hudiChanges` | Append-only arrays, checkpointed immutable partitions, JSON Lines files, Iceberg, Delta and Hudi change feeds, custom cursors |
| Planning | `plan` | Dependency order, named flows, cycle detection, expectation metadata |
| Streaming | `streamingTable`, `createStreamingTable`, `appendFlow` | Independent offsets, multiple sources per target, bounded backfills, one-time flows |
| Aggregation | `aggregate`, [`aggregateByKey`](docs/pipelines.md#incremental-grouped-totals) | Running totals across a stream or by key, with durable positions and updates to affected groups |
| Batch | `materializedView`, `temporaryView` | Full-input refresh, typed multi-input callbacks, update-scoped intermediates |
| Incremental SQL | [`incrementalView`](docs/pipelines.md#maintain-an-enzyme-view) | Apply changed result groups and commit an Enzyme cursor with downstream updates |
| Flink | [`fromFlinkChangelog`](docs/pipelines.md#consume-a-flink-changelog) | Apply ordered updates and retractions from a replayable log, with one checkpoint for the offset and downstream tables |
| Quality | `expect` | Warn, drop, or fail with counts per rule and dataset |
| Change data capture | `autoCdc`, `autoCdcFromSnapshot` | Current state, version history, deletes, composite keys, late feed events, snapshot comparison |
| Recovery | `run`, `read`, `scan`, `history` | In-memory state or [durable SQLite staging](docs/pipelines.md#stage-large-commits-and-snapshot-bootstraps), range scans, atomic commits, concurrent writer detection, full refresh |
| Jobs | `runJob`, `fileArrivals` | Task graph, bounded concurrency, upstream results, retries, conditional execution, file arrival polling |
| SQL | `lakeflow/sql` | Parameterized embedded Spark SQL over named row sets |
| Iceberg | `lakeflow/iceberg` | Local and [REST catalog](docs/pipelines.md#follow-an-iceberg-rest-catalog) v2 and v3 changelogs, snapshot bootstrap, keyed merges, local full-table publication |
| Delta | `lakeflow/delta` | Versioned feed ingestion, snapshot bootstrap, keyed overwrite reconciliation, merges, full-table publication |
| Hudi | [`hudiChanges`](docs/pipelines.md#follow-a-hudi-table) | Whole commits with snapshot bootstrap, restartable SQLite staging and keyed changes for Iceberg and Delta merges |
| Sharing | [`lakeflow/sharing`](docs/pipelines.md#follow-a-shared-delta-table) | Checkpointed Delta change feeds from an OpenSharing recipient |
| Delivery | `deliver` | Separate offsets per stream and destination, acknowledgement after each successful batch, replay after process exit |
| CLI | `lakeflow` | JSON plan, update, table contents and event history |

See the [pipeline guide](docs/pipelines.md) for behavior and examples.
