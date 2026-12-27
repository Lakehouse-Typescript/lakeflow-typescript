import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { readParquet } from 'daft-typescript';
import { SqlSession, icebergSource } from 'iceberg-sql';
import { defineSchema, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { Pipeline, fromPartitions } from 'lakeflow-typescript';
import { Operator } from 'opendal-typescript';
import { writeParquet } from 'parquet-typescript';

const root = await mkdtemp(join(tmpdir(), 'partition-replay-'));
const checkpoint = join(root, 'state.sqlite');
const location = join(root, 'orders');
const store = new Operator('memory');
const first = 9007199254740993n;
const reads = [];
const columns = [
  { name: 'id', type: 'long' },
  { name: 'time', type: 'timestamptz' },
  { name: 'cents', type: 'int' },
];

function put(name, id, time, cents) {
  return store.write('inbox/' + name + '.parquet', writeParquet(columns, [{ id, time, cents }]));
}

function resume() {
  const job = new Pipeline('sales', { checkpoint });
  const orders = job.connect(
    'orders',
    fromPartitions({
      id: 'inbox-v1',
      async *list() {
        const files = await store.lister('inbox/', { glob: '*.parquet' });
        try {
          for await (const entry of files) yield entry.path();
        } finally {
          await files.close();
        }
      },
      async read(key) {
        reads.push(key);
        const file = await store.openRangeSource(key);
        const rows = await readParquet(file, { timestamps: 'date' }).collect();
        return rows.map(({ id, time, cents }) => ({ id, event_ms: BigInt(time.getTime()), cents }));
      },
    }),
  );
  return {
    run: () => job.run(),
    deliver: (write = insert) => job.deliver('warehouse', orders, write),
  };
}

// Order IDs are immutable. Replaying a committed batch leaves existing rows intact.
async function insert(rows) {
  const table = await LocalTable.open(location);
  await table.mergeInto(rows, { keys: ['id'], whenMatched: null, whenNotMatched: (row) => row });
}

try {
  await LocalTable.create(
    location,
    defineSchema([required('id', 'long'), required('event_ms', 'long'), required('cents', 'int')]),
    { formatVersion: 2 },
  );
  await put('b', first, -1n, 120);
  await put('c', first + 1n, 1500n, 250);
  assert.equal((await resume().run()).hasMore, true);

  // Simulate an interruption between committing the table and recording delivery.
  const interrupted = new Error('restart after commit');
  await assert.rejects(
    resume().deliver(async (rows) => {
      await insert(rows);
      throw interrupted;
    }),
    (error) => error === interrupted,
  );
  assert.equal(await resume().deliver(), 1);
  assert.equal(await resume().deliver(), 0);

  // A filename that sorts before a completed key is still a new partition.
  await put('a', first + 2n, 2250n, 350);
  let update;
  do {
    update = await resume().run();
    await resume().deliver();
  } while (update.hasMore);
  assert.equal((await resume().run()).metrics[0].written, 0);
  assert.equal(await resume().deliver(), 0);
  assert.deepEqual(reads.sort(), ['inbox/a.parquet', 'inbox/b.parquet', 'inbox/c.parquet']);

  const sql = new SqlSession().register('orders', icebergSource(await LocalTable.open(location)));
  const { rows } = await sql.query('SELECT id, event_ms, cents FROM orders ORDER BY id');
  assert.deepEqual(rows, [
    [first, -1n, 120],
    [first + 1n, 1n, 250],
    [first + 2n, 2n, 350],
  ]);
  console.log(
    'Verified',
    rows.length,
    'orders and',
    rows.reduce((sum, row) => sum + row[2], 0),
    'cents',
  );
} finally {
  await store.close();
  await rm(root, { recursive: true, force: true });
}
