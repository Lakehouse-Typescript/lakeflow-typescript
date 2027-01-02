# Black-box pipeline checks

Run these commands from `lakeflow-typescript` with Node.js 24.16+, npm,
Git and the sibling projects’ development dependencies installed. PostgreSQL
runs as a regular user. Kafka and PostgreSQL use temporary local services.

```sh
node workloads/run.mjs --list
node workloads/run.mjs
node workloads/run.mjs revenue mirror --sizes=257,10000 --samples=3
node workloads/run.mjs --benchmark
node workloads/run.mjs --sizes=1000000 --timeout-ms=240000
```

The default checks 1,000 inputs per pipeline. The benchmark checks 1,000,
10,000 and 100,000 with three fresh workers per size. The last command runs a
single larger sample per pipeline. Pick any integer size starting at 32.
Each worker has a two-minute deadline by default.

## What the pipelines prove

| Pipeline                 | Application path                                                                                                    | Independent check                                                                                                              |
| ------------------------ | ------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------ |
| [revenue](revenue.mjs)   | Filter Parquet orders, encode Arrow IPC, join prices in DuckDB and sort depot totals with pandas                    | Every accepted row plus a JavaScript ledger of counts, signed cents and maximum 64-bit IDs                                     |
| [replay](replay.mjs)     | Consume Kafka through Beam, store Chronon features, reopen the consumer between checkpoint and offset commit        | All offsets and duplicate counts plus 44 point-in-time sums and counts for online and training reads                           |
| [mirror](mirror.mjs)     | Write and correct Delta, read a Spark projection and sync an Iceberg mirror with XTable                             | All current and historical rows, filtered web orders and the snapshot ID after a repeated sync                                 |
| [retry](retry.mjs)       | Stream Avro into PostgreSQL over COPY, fail the Airflow task after commit, then reconnect and retry                 | Two full batches received, exactly one batch inserted, the successful attempt passed to the audit and every settlement checked |
| [forecast](forecast.mjs) | Read CSV with pandas, reverse NumPy rows, fit a scaled regression, reload JSON and summarize predictions with SciPy | Every feature, target and held-out prediction plus the mean against a known linear function within 1e-8                        |
| [vision](vision.mjs)     | Encode a Skia frame, decode with FFmpeg, rotate and find contours with OpenCV, archive with ImageMagick             | Every rotated RGBA byte and bounding box from the original geometry                                                            |

Kafka uses one local broker and a manual consumer assignment. The recovery
case reopens a consumer against durable feature state. Payment replay uses a
primary key and SQL conflict handling. These checks characterize application
recovery under those specific conditions.

## Current working trees

The default runner copies tracked and non-ignored untracked files into a new
temporary build directory. It includes staged and unstaged content and honors
deletions. Each checkout builds with its installed dependencies. Airflow builds
its core package. For the full suite, runtime links select 22 direct local
packages and local DataFusion, Spark SQL and DataSketches where installed.
Other dependencies use each checkout’s existing installation.

Each scenario imports its packages by public name inside a disposable consumer.
The default runner removes the build directory after the run. Use `--built`
for a quick check of the existing sibling builds. To repeat several runs
against one snapshot, start with the standalone builder and use its printed
absolute directory.

```sh
node workloads/build.mjs
export PIPELINE_BUILDS=/absolute/path/printed/by/the/builder
node workloads/run.mjs --benchmark
node workloads/run.mjs --sizes=1000000 --timeout-ms=240000
node --test workloads/scenarios.test.mjs
unset PIPELINE_BUILDS
```

## Compare two builds

Save a build before editing the packages and another after the changes.
Pass the two printed paths in that order. The same runner and scenario
verifiers exercise both builds.

```sh
node workloads/compare.mts /path/to/before /path/to/after --sizes=100000,1000000 --samples=3 --timeout-ms=240000
```

Each pair starts two fresh workers in sequence. The first build alternates
between repetitions. The report in `runs/paired-*/report.md` gives median
wall times, percentage of time saved, pair wins and peak memory. Paired
savings report the median percentage saved across adjacent runs. This helps
compare the builds when machine load changes between repetitions.
Timing comparisons require a complete set of passing pairs with matching
input counts. The adjacent JSON records each sample and both build manifests.

## Reading results

Each run prints the path to `runs/pipelines-*/report.md` and writes
`results.json` alongside it. Full-suite runs also compile the representative
[consumer expressions](contracts.mts) in strict TypeScript mode. This checks
the public types at the call sites and skips dependency declaration internals.
The run exits successfully when every requested check passes. Each failure
keeps the stage and diagnostic for review while the remaining jobs continue.

- Compare sizes within each workload. Inputs are orders, events, payments,
  training rows or actual frame pixels. Each training row has one held-out
  prediction. A frame can include padding to keep a rectangular shape.
- Samples run serially. The starting pipeline rotates and the size order
  alternates. Each starts a fresh process. Elapsed time covers the workload
  from service setup to shutdown. Imports, fixture creation, reference work
  and verification are measured separately or outside that interval.
- Throughput is actual input units divided by median elapsed seconds. A
  complete set of passing repetitions earns a timing summary. Inspect the
  range and host load to judge variability. Stage medians describe named
  operations, with remaining setup and cleanup included in wall time.
- Peak RSS is the largest worker high-water mark through processing, including
  module imports, fixtures and reference data. JSON also carries process CPU
  time, import time, every stage, checked values, package versions and the
  revision, dirty flag and source digest for each fresh build.
- These are local, end-to-end batch measurements. Use matching machines,
  temporary storage and system load for comparisons across runs.

## Check the harness

```sh
node --test workloads/runner.test.mjs workloads/compare.test.mts
node --test workloads/scenarios.test.mjs
node workloads/check-types.mjs
```

The runner tests cover scheduling, deadlines, failures and statistics.
The scenario tests use existing builds, run each workflow at 257 inputs
and change a value after verification to confirm that its checker catches it.
All commands are local and opt-in.
