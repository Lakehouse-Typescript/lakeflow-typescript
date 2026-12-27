import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createTable, openTable, s } from 'delta-typescript';
import { defineSchema, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { Pipeline } from 'lakeflow-typescript';
import { deltaChanges, mergeDelta, publishDelta } from 'lakeflow-typescript/delta';
import { icebergChanges, mergeIceberg } from 'lakeflow-typescript/iceberg';

const root = await mkdtemp(join(tmpdir(), 'lakeflow-'));
const input = join(root, 'orders');
const mirror = join(root, 'iceberg');
const output = join(root, 'verified');
const keys = ['id'];
const schema = s.struct({ id: s.long(), cents: s.integer() });

async function refresh(name, connector, write) {
  const pipeline = new Pipeline(name, { checkpoint: join(root, 'state.sqlite') });
  const changes = pipeline.connect('changes', connector);
  await pipeline.run();
  const count = await pipeline.deliver('orders', changes, write);
  console.log(name, count, 'changes');
}

async function transfer() {
  await refresh('from_delta', deltaChanges(input, { keys }), async (rows) =>
    mergeIceberg(await LocalTable.open(mirror), rows, keys),
  );
  await refresh('from_iceberg', icebergChanges(mirror, { keys }), async (rows) =>
    mergeDelta(await openTable(output), rows, keys),
  );
  const sort = (rows) => rows.sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0));
  assert.deepEqual(sort(await (await openTable(output)).read()), sort(await (await openTable(input)).read()));
}

try {
  const source = await createTable(input, schema, {
    changeDataFeed: true,
    rows: [
      { id: 1n, cents: 200 },
      { id: 2n, cents: 300 },
    ],
  });
  await LocalTable.create(mirror, defineSchema([required('id', 'long'), required('cents', 'int')]), {
    formatVersion: 2,
  });
  await createTable(output, schema);
  await transfer();
  await publishDelta(source, [
    { id: 1n, cents: 250 },
    { id: 3n, cents: 400 },
  ]);
  await transfer();
  await transfer();
  console.table(await (await openTable(output)).read());
} finally {
  await rm(root, { recursive: true, force: true });
}
