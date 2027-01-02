// Run after building LakeFlow.
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { DatabaseSync } from 'node:sqlite';
import { createPlan, runCheckpointReplay, checkHistory } from 'lakeflow/replay';
import { openWriter, publishSqlite, readCheckpoint } from 'lakeflow/checkpoints';
import { SqliteStore } from 'lakeflow/checkpoints/sqlite';

const first = 9007199254740992n;
const events = Array.from({ length: 48 }, (_, i) => ({
  tenant: i % 2 ? 'west' : 'east',
  id: first + BigInt(Math.floor(i / 2) % 8),
  revision: Math.floor(i / 16),
  temp_mc: -4123 + i,
}));
const plan = createPlan(events, {
  seed: 29,
  shuffleWindow: 48,
  duplicateRate: 0.4,
  restartRate: 0.2,
  lostAckRate: 0.3,
});
const options = {
  pipeline: 'cold',
  sinks: ['archive', 'latest'],
  retention: 1,
  start: new Map([[0, first]]),
};
const stopAt = first + 23n;
const cursor = (dir) => join(dir, 'cursor.sqlite');
const effects = (dir) => join(dir, 'effects.sqlite');

async function run(dir, interrupt) {
  let store, writer;
  let retries = 0;
  const db = new DatabaseSync(effects(dir));
  try {
    db.exec(`
      PRAGMA journal_mode=WAL;
      PRAGMA synchronous=FULL;
      CREATE TABLE IF NOT EXISTS archive (delivery INTEGER PRIMARY KEY, tenant TEXT, id INTEGER, revision INT, temp_mc INT);
      CREATE TABLE IF NOT EXISTS latest (tenant TEXT, id INTEGER, revision INT, temp_mc INT, PRIMARY KEY (tenant,id));
    `);
    const insert = db.prepare('INSERT INTO archive VALUES (?, ?, ?, ?, ?)');
    const upsert = db.prepare(`INSERT INTO latest VALUES (?, ?, ?, ?)
      ON CONFLICT (tenant, id) DO UPDATE SET revision=excluded.revision, temp_mc=excluded.temp_mc
      WHERE excluded.revision > latest.revision`);
    const select = db.prepare('SELECT tenant, id, revision, temp_mc FROM latest');
    select.setReadBigInts(true);
    const report = await runCheckpointReplay(
      plan,
      {
        start: options.start,
        version: 'readings/v1',
        loseAckAt: 'latest',
        async open(source) {
          store?.close();
          store = new SqliteStore(cursor(dir));
          writer = await openWriter(store, { ...options, source });
          return writer;
        },
        async publish(row, delivery) {
          const { from } = delivery.batch.ranges[0];
          const values = [row.tenant, row.id, row.revision, row.temp_mc];
          const result = await publishSqlite(db, delivery, () => {
            if (delivery.sink === 'archive') {
              insert.run(from, ...values);
            } else {
              upsert.run(...values);
            }
          });
          if (!result.written) {
            retries++;
          }
          if (interrupt && from === stopAt && delivery.sink === 'latest') {
            process.kill(process.pid, 'SIGKILL');
          }
          return result;
        },
        read() {
          return select
            .all()
            .map((row) => ({ ...row, revision: Number(row.revision), temp_mc: Number(row.temp_mc) }));
        },
      },
      { key: (row) => [row.tenant, row.id], revision: (row) => row.revision },
    );
    assert(report.ok);
    assert(checkHistory(plan, report.history, report.skippedSteps).ok);
    assert(report.skippedSteps > 0);
    assert.equal(report.actualRows, 16);
    assert.equal(db.prepare('SELECT count(*) AS n FROM archive').get().n, events.length);
    assert.equal(db.prepare('SELECT count(*) AS n FROM lakehouse_receipts_v1').get().n, events.length * 2);
    assert.equal(retries, report.lostAcks + 1);
    const checkpoint = await writer.snapshot();
    assert.equal(checkpoint.pending, null);
    assert.equal(checkpoint.offsets.get(0), first + 48n);
    console.log('Recovered 48 archive rows, 16 latest readings and 96 sink receipts.');
    console.log(
      'Skipped',
      report.skippedSteps,
      'durable steps and verified',
      retries,
      'destination retries.',
    );
  } finally {
    db.close();
    store?.close();
  }
}

if (process.argv[2] === '--interrupt') {
  await run(process.argv[3], true);
} else {
  const dir = await mkdtemp(join(tmpdir(), 'checkpoint-replay-'));
  try {
    const child = spawnSync(process.execPath, [fileURLToPath(import.meta.url), '--interrupt', dir], {
      timeout: 30_000,
      encoding: 'utf8',
    });
    assert.equal(child.signal, 'SIGKILL', child.stderr);
    const store = new SqliteStore(cursor(dir), { readOnly: true });
    try {
      const partial = await readCheckpoint(store, options.pipeline);
      assert.equal(partial.offsets.get(0), stopAt);
      assert.ok(BigInt(partial.completed.length) < stopAt - first);
      assert.equal(partial.pending.ranges[0].from, stopAt);
      assert.deepEqual([...partial.pending.receipts.keys()], ['archive']);
    } finally {
      store.close();
    }
    await run(dir, false);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}
