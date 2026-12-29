import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { deserialize, serialize } from 'node:v8';
import { collectSink, StreamExecutionEnvironment, TableEnvironment } from 'flink-typescript';
import { Pipeline, fromFlinkChangelog } from 'lakeflow-typescript';
import { RocksDB, WriteBatch } from 'rocksdb-typescript';

const root = await mkdtemp(join(tmpdir(), 'lakeflow-flink-'));
const log = join(root, 'sales');
const checkpoint = join(root, 'daily.sqlite');

async function publish() {
  const env = new StreamExecutionEnvironment();
  const orders = TableEnvironment.create(env).fromDataStream(
    env.fromElements(
      { region: 'west', amount: 12 },
      { region: 'east', amount: 4 },
      { region: 'west', amount: 20 },
    ),
  );
  const totals = orders.aggregate({
    groupBy: ['region'],
    aggregates: [{ function: 'sum', column: 'amount', as: 'total' }],
  });
  const sink = totals.toChangelogStream().sinkTo(collectSink());
  const changes = sink.valueFrom(await env.execute('regional-totals')).map(({ value }) => value);

  // Publish the bounded result and its end offset together in a fresh log.
  const db = RocksDB.open(log, { errorIfExists: true });
  try {
    const writes = new WriteBatch();
    for (let i = 0; i < changes.length; i += 2) {
      writes.put('page:' + i, serialize({ offset: BigInt(i), changes: changes.slice(i, i + 2) }));
    }
    db.write(writes.put('end', String(changes.length)), { sync: true });
  } finally {
    db.close();
  }
}

async function consume() {
  const db = RocksDB.open(log, { readOnly: true });
  try {
    const end = BigInt(db.getText('end'));
    const source = fromFlinkChangelog({
      id: 'regional-totals',
      keys: ['region'],
      read(offset) {
        if (offset === end) return { offset, changes: [] };
        const page = deserialize(db.get('page:' + offset));
        return { ...page, hasMore: offset + BigInt(page.changes.length) < end };
      },
    });
    const job = new Pipeline('daily', { checkpoint });
    const sales = job.incrementalView('sales', source);
    const update = await job.run();
    return { update, rows: job.read(sales) };
  } finally {
    db.close();
  }
}

try {
  await publish();
  // Reopen both stores for every page, including a final idle restart.
  let result;
  do {
    result = await consume();
  } while (result.update.hasMore);
  assert.deepEqual(result.rows, [
    { region: 'west', total: 32 },
    { region: 'east', total: 4 },
  ]);
  assert.equal((await consume()).update.metrics[0].written, 0);
  console.table(result.rows);
} finally {
  await rm(root, { recursive: true, force: true });
}
