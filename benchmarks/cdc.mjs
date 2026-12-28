import assert from 'node:assert/strict';
import { mkdtempSync, rmSync, statSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { DatabaseSync } from 'node:sqlite';
import { Pipeline } from 'lakeflow-typescript';

const keys = Number(process.argv[2] ?? 100_000);
const size = Number(process.argv[3] ?? 5000);
if (![keys, size].every((n) => Number.isSafeInteger(n) && n > 0))
  throw new Error('Expected positive key and batch counts');
const directory = mkdtempSync(join(tmpdir(), 'lakeflow-keyed-'));
const checkpoint = join(directory, 'ledger.sqlite');
function open() {
  const pipeline = new Pipeline('bench', { checkpoint });
  const source = pipeline.connect('feed', {
    id: 'events',
    read(cursor = 0) {
      if (cursor === keys) return { rows: [{ id: 0, seq: 1 }], cursor: keys + 1 };
      const count = Math.max(0, Math.min(keys - cursor, size));
      return {
        rows: Array.from({ length: count }, (_, i) => ({ id: cursor + i, seq: 2 })),
        cursor: cursor + count,
      };
    },
  });
  pipeline.autoCdc('history', source, { keys: ['id'], sequenceBy: (r) => r.seq, storedAs: 2 });
  return pipeline;
}
try {
  const p = open();
  const started = performance.now();
  for (let offset = 0; offset < keys; offset += size) await p.run();
  const ingestMs = Math.round(performance.now() - started);
  const db = new DatabaseSync(checkpoint);
  try {
    db.exec(`CREATE TABLE writes(ordinal INTEGER);
      CREATE TRIGGER count_writes AFTER UPDATE ON cdc_groups BEGIN INSERT INTO writes VALUES (NEW.ordinal); END;`);
    const before = performance.now();
    const update = await open().run();
    const lateEventMs = Math.round(performance.now() - before);
    assert.equal(update.metrics[1].total, keys + 1);
    assert.deepEqual(
      db
        .prepare('SELECT ordinal FROM writes')
        .all()
        .map((r) => r.ordinal),
      [0],
    );
    assert.deepEqual(
      [...open().rows('history', { limit: 2 })].map((r) => [r.__START_AT, r.__END_AT]),
      [
        [1, 2],
        [2, null],
      ],
    );
    assert.equal((await open().run()).metrics[1].written, 0);
    assert.equal(db.prepare('SELECT count(*) AS n FROM writes').get().n, 1);
    console.log(
      JSON.stringify({
        keys,
        size,
        ingestMs,
        lateEventMs,
        groupsUpdated: 1,
        metadataBytes: db.prepare('SELECT length(state) AS size FROM pipelines').get().size,
        checkpointMiB: Math.round(statSync(checkpoint).size / 1048576),
      }),
    );
  } finally {
    db.close();
  }
} finally {
  rmSync(directory, { recursive: true, force: true });
}
