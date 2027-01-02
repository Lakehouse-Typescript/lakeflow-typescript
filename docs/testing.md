# Check failure recovery and concurrent histories

[Modules](../README.md#modules) · [Replay plans](replay.md) · [Workloads](../workloads/README.md)

After `npm run build`, use `node dist/cli.js` in place of `lakeflow`. Choose a fresh output path for each run. The runner records the first unsuccessful seed or the last successful seed.

```sh
lakeflow simulate --seed 41 --seeds 100 --out register.json
lakeflow simulate --scenario delivery --seed 41 --rounds 30 --out delivery.json
lakeflow stress --workers 4 --rounds 8 --out threads.json
lakeflow verify-history register.json
lakeflow verify-history delivery.json
lakeflow verify-history threads.json --max-states 100000
```

## Reproduce a failure

`simulate` drives several virtual clients against a fresh compare-and-swap register. The scheduler chooses event ordering, delays, partitions, disk-full errors, crashes and lost replies from a 32-bit seed. Each operation records its invocation and completion. Repeat the recorded seed, workers and rounds with the same build to replay that schedule.

`simulate --scenario delivery` drives the real checkpoint writer with two simulated destinations. Each batch encounters an interruption, a lost reply or a writer takeover. The destinations record durable effects once per token. The checker verifies the active writer, contiguous sink ranges, acknowledgements and the final offset. Use `simulateDelivery({ store, seed, rounds })` to run the same scenario against a fresh isolated checkpoint store.

`Simulation` in `lakeflow/simulation` exposes the virtual clock, `schedule`, `random`, `request`, `crash`, `restart`, `partition` and `diskFull`. Its clock advances between scheduled callbacks. A lost reply executes the callback before returning `lost-reply`. The other injected failures stop the request before execution. Use the scheduler for every source of time and randomness in a custom model. External I/O and process scheduling follow the host clock.

`stress` uses separate Node.js worker threads and real SQLite connections. The workers start together and record observations against one disposable ledger. Use the saved history to review the actual interleaving. The register checks allow up to 250 total worker rounds, with up to 32 real workers.

## Interpret the result

`checkRegister` from `lakeflow/verification` searches for a serial order of reads, writes and conditional writes compatible with the observed intervals of a single string-or-null register. The initial value defaults to `null`. A confirmed failure has no effect. A write with an unknown outcome may take effect after the client stops waiting.

| Verdict | Meaning |
| --- | --- |
| `valid` | One legal order explains the observations |
| `invalid` | The search ruled out every legal order, or a delivery invariant failed |
| `inconclusive` | The search reached its state or operation limit |

Both invalid and inconclusive histories return a nonzero CLI exit status. The default budget is 50,000 states and the checker supports 512 non-failed operations per register. Use a separate check for each independent key. Cross-key transaction isolation requires a transaction model.

A custom trusted ESM module may export `simulate({ seed, workers, rounds })` returning `{ history, trace }`. Supply it with `lakeflow simulate ./scenario.mjs`. Use an array of `RegisterOperation` records with unique IDs, worker names, integer start and end ticks, a kind, value and outcome. For a successful `cas`, include `expected` and the boolean `applied`. Keep a final read after the workload.

`checkDeliveries(events, sinks, start, expectedEnd)` accepts claims, durable effects and acknowledgements in commit order for a single source partition. Omit `expectedEnd` to check an in-progress prefix. `minimize(steps, fails)` reruns candidate schedules and removes steps that preserve the same failure. Make `fails` compare the exact invariant you want to reproduce.

## Local checks

- `npm test` builds LakeFlow, checks consumer types and runs the local suite.
- `npm run test:package` installs a fresh archive, checks the standalone CLI and loads all exports with their peers.
- `npm run test:local` compiles isolated Iceberg and Delta checkouts and runs the suite against those builds.
- `npm run test:search` exercises installed Lucene, FAISS and Qdrant builds. `npm run test:reference` compares Arrow, Avro and ProtoJSON with the [Python libraries](types.md).
- `npm run test:workloads` exercises the workload runner, corruption checks and embedded FoundationDB coordination. `lakeflow bench --list` lists all six workloads. Use `lakeflow bench --built --sizes=257` for a small run.

The [workload suite](../workloads/README.md) runs locally with Node.js 24.16+ and sibling builds. Set `LAKEFLOW_WORKSPACE` to the directory containing the checkouts when running from an installed archive. Use `PIPELINE_BUILDS` to select an isolated benchmark snapshot.
