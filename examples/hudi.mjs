import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createTable, MemoryStorage, s } from 'hudi-typescript';
import { defineSchema, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { createTable as createDelta, openTable as openDelta, s as delta } from 'delta-typescript';
import { hudiChanges, Pipeline } from 'lakeflow';
import { mergeIceberg } from 'lakeflow/iceberg';
import { mergeDelta } from 'lakeflow/delta';

const dir = await mkdtemp(join(tmpdir(), 'hudi-report-'));
const iceberg = join(dir, 'iceberg'),
  orders = join(dir, 'delta');
const keys = ['id'];
const source = await createTable(
  new MemoryStorage(),
  s.struct({ id: s.string(), city: s.string(), cents: s.long() }),
  { recordKey: 'id', partitionBy: 'city', type: 'merge-on-read' },
);

// Reopen the pipeline for each page and resume each destination independently.
async function update() {
  const pipeline = new Pipeline('orders', { checkpoint: join(dir, 'progress.sqlite') });
  const changes = pipeline.connect('orders', hudiChanges(source, { keys, maxCommits: 1, batchSize: 1 }));
  const result = await pipeline.run();
  const a = await pipeline.deliver('iceberg', changes, async (rows) =>
    mergeIceberg(await LocalTable.open(iceberg), rows, keys),
  );
  const b = await pipeline.deliver('delta', changes, async (rows) =>
    mergeDelta(await openDelta(orders), rows, keys),
  );
  assert.equal(a, b);
  return { count: a, more: Boolean(result.hasMore) };
}

try {
  await LocalTable.create(
    iceberg,
    defineSchema([required('id', 'string'), required('city', 'string'), required('cents', 'long')]),
  );
  await createDelta(orders, delta.struct({ id: delta.string(), city: delta.string(), cents: delta.long() }));
  const first = await source.upsert([
    { id: 'a', city: 'Oslo', cents: 9007199254740993n },
    { id: 'b', city: 'Paris', cents: 1250n },
  ]);
  const second = await first.update({ where: "id = 'a'", values: { city: 'Bergen' } });
  const last = await second.delete({ where: "id = 'b'" });
  assert.deepEqual(await update(), { count: 2, more: true });
  assert.deepEqual(await update(), { count: 1, more: true });
  assert.deepEqual(await update(), { count: 1, more: false });
  assert.deepEqual(await update(), { count: 0, more: false });
  const expected = await last.read();
  assert.deepEqual(await Array.fromAsync((await LocalTable.open(iceberg)).scan()), expected);
  assert.deepEqual(await (await openDelta(orders)).read(), expected);
  console.log('Hudi, Iceberg and Delta agree', expected);
} finally {
  await rm(dir, { recursive: true, force: true });
}
