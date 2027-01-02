import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  checkHistory,
  createPlan,
  parsePlan,
  ReplayError,
  runCheckpointReplay,
  serializePlan,
} from 'lakeflow/replay';

const model = { key: (row) => row.id, revision: (row) => row.revision };
const seed = { seed: 19, shuffleWindow: 8, lostAckRate: 1, restartRate: 1, duplicateRate: 1 };
const plan = createPlan(
  Array.from({ length: 8 }, (_, i) => ({
    id: 9007199254740995n + BigInt(i),
    revision: 1,
    payload: Uint8Array.of(i),
  })),
  seed,
);
const first = 9007199254740999n;

function fixture() {
  const start = new Map([
    [0, first],
    [1, first + 10n],
  ]);
  const progress = {
    pipeline: 'orders',
    source: '',
    offsets: new Map(start),
    sinks: ['archive', 'ledger', 'latest'],
    pending: null,
  };
  const snapshots = [],
    calls = [],
    rows = new Map();
  let epoch = 0n;
  const adapter = {
    start,
    partition: (row) => Number(row.id % 2n),
    version: 'orders/v1',
    loseAckAt: 'ledger',
    async open(source, restart) {
      assert.ok(!progress.source || progress.source === source, 'source changed');
      progress.source = source;
      if (restart) {
        snapshots.push(structuredClone(progress));
      }
      return {
        epoch: ++epoch,
        snapshot: () => structuredClone(progress),
        async run(batch, deliver) {
          const range = batch.ranges[0];
          if (progress.offsets.get(range.partition) === range.to) {
            return;
          }
          assert.equal(progress.offsets.get(range.partition), range.from);
          const pending = (progress.pending ??= { ...batch, receipts: new Map() });
          for (const sink of progress.sinks) {
            if (!pending.receipts.has(sink)) {
              const token = [batch.id, sink].join('/');
              const receipt = await deliver({
                batch,
                source,
                sink,
                token,
                epoch,
                pipeline: progress.pipeline,
              });
              pending.receipts.set(sink, receipt);
            }
          }
          progress.offsets.set(range.partition, range.to);
          progress.pending = null;
        },
      };
    },
    async publish(row, delivery) {
      const { sink, token, epoch } = delivery;
      calls.push({ sink, token, epoch });
      if (sink === 'archive') {
        row.payload.fill(255);
      }
      if (sink === 'latest') {
        rows.set(row.id, row);
      }
      return sink === 'ledger' ? { receipt: token } : token;
    },
    read: () => rows.values(),
  };
  return { adapter, calls, snapshots, progress };
}

test('scheduled losses leave prior receipts intact and retry the same token under a newer epoch', async () => {
  const { adapter, snapshots, calls, progress } = fixture();
  const report = await runCheckpointReplay(plan, adapter, model);
  assert(report.ok && checkHistory(plan, report.history).ok);
  assert.equal(report.skippedSteps, 0);
  assert.equal(report.publications, 32);
  assert.equal(report.lostAcks, 8);
  assert.equal(report.retries, 8);
  assert.equal(report.duplicates, 8);
  assert.equal(snapshots.length, 8);
  for (const [i, snapshot] of snapshots.entries()) {
    assert.deepEqual([...snapshot.pending.receipts.keys()], ['archive']);
    const batch = calls.slice(4 * i, 4 * i + 4);
    assert.deepEqual(
      batch.map((call) => call.sink),
      ['archive', 'ledger', 'ledger', 'latest'],
    );
    assert.equal(batch[1].token, batch[2].token);
    assert(batch[1].epoch < batch[2].epoch);
  }
  assert.deepEqual(
    progress.offsets,
    new Map([
      [0, first + 4n],
      [1, first + 14n],
    ]),
  );
  const done = await runCheckpointReplay(parsePlan(serializePlan(plan)), adapter, model);
  assert(done.ok && checkHistory(plan, done.history, done.skippedSteps).ok);
  assert.equal(done.writes, 0);
  assert.equal(done.restarts, 0);
  assert.equal(done.publications, 0);
  assert.equal(done.skippedSteps, plan.steps.length);
  assert.equal(calls.length, 32);
});

test('restart resumes a partially acknowledged retry and verifies all source rows', async () => {
  const { adapter, calls, progress } = fixture();
  const fault = new Error('lost connection');
  await assert.rejects(
    runCheckpointReplay(
      plan,
      {
        ...adapter,
        publish(row, delivery, step) {
          if (delivery.sink === 'latest' && calls.length === 15) {
            throw fault;
          }
          return adapter.publish(row, delivery, step);
        },
      },
      model,
    ),
    (error) => error instanceof ReplayError && error.cause === fault,
  );
  assert.deepEqual([...progress.pending.receipts.keys()], ['archive', 'ledger']);
  const resumed = await runCheckpointReplay(plan, adapter, model);
  assert.equal(resumed.skippedSteps, 14);
  assert.equal(resumed.history[0].step.kind, 'retry');
  assert.equal(resumed.actualRows, plan.events.length);
  assert(resumed.ok && checkHistory(plan, resumed.history, resumed.skippedSteps).ok);
  assert.equal(resumed.publications, 17);
  assert.equal(calls.length, 32);
  assert.equal(checkHistory(plan, resumed.history).ok, false);
  assert.throws(() => checkHistory(plan, [], -1), RangeError);
});

test('offsets must describe the same ordered plan and source before a delivery can be skipped', async () => {
  const { adapter, progress, calls } = fixture();
  progress.offsets.set(0, first + 1000n);
  await assert.rejects(runCheckpointReplay(plan, adapter, model), /prefix/);
  assert.equal(calls.length, 0);
  progress.offsets.set(0, first);
  await assert.rejects(runCheckpointReplay(plan, { ...adapter, version: 'v2' }, model), /source changed/);
  await assert.rejects(
    runCheckpointReplay(plan, { ...adapter, partition: () => 0 }, model),
    /source changed/,
  );
  const changed = parsePlan(serializePlan(plan));
  changed.events[0].payload[0]++;
  await assert.rejects(runCheckpointReplay(changed, adapter, model), /source changed/);
  assert.equal(calls.length, 0);
});

test('an undefined rejection before the scheduled loss is a real publication failure', async () => {
  const { adapter } = fixture();
  await assert.rejects(
    runCheckpointReplay(
      plan,
      {
        ...adapter,
        publish: () => Promise.reject(undefined),
      },
      model,
    ),
    (error) => error instanceof ReplayError && error.cause === undefined,
  );
});

test('an invalid sink, a real publication error and a missing restart all fail visibly', async () => {
  const { adapter, calls } = fixture();
  await assert.rejects(
    runCheckpointReplay(plan, { ...adapter, loseAckAt: 'unknown' }, model),
    /selected sink/,
  );
  assert.equal(calls.length, 0);
  const broken = fixture().adapter;
  const failure = new Error('Simulated lost destination acknowledgement');
  await assert.rejects(
    runCheckpointReplay(
      plan,
      {
        ...broken,
        publish: (_, { sink }) => {
          if (sink === 'ledger') {
            throw failure;
          }
          return 'ok';
        },
      },
      model,
    ),
    (error) => error instanceof ReplayError && error.cause === failure,
  );
  const stale = fixture().adapter;
  const writer = await stale.open('chosen');
  await assert.rejects(
    runCheckpointReplay(
      plan,
      {
        ...stale,
        open: (source) => ({ ...writer, snapshot: () => ({ ...writer.snapshot(), source }) }),
      },
      model,
    ),
    /newer writer epoch/,
  );
});
