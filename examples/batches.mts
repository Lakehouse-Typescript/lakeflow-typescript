import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Pipeline, jsonFiles } from 'lakeflow-typescript';

const directory = await mkdtemp(join(tmpdir(), 'lakeflow-orders-'));
try {
  await writeFile(
    join(directory, 'orders.jsonl'),
    [100, 250, 90, 10, 50].map((cents) => JSON.stringify({ cents })).join('\n'),
  );
  const pipeline = new Pipeline('orders', { checkpoint: join(directory, 'state.sqlite') });
  const input = pipeline.connect(
    'orders',
    jsonFiles(directory, {
      batchSize: 2,
      decode(value) {
        if (typeof value !== 'object' || !value || !('cents' in value) || typeof value.cents !== 'number')
          throw new Error('Expected cents');
        return { cents: value.cents };
      },
    }),
  );
  const totals = pipeline.aggregate('totals', input, { orders: 0, cents: 0 }, (total, order) => ({
    orders: total.orders + 1,
    cents: total.cents + order.cents,
  }));
  for (;;) {
    const update = await pipeline.run();
    console.log('Update', update.version, pipeline.read(totals)[0]);
    if (!update.hasMore) break;
  }
  await pipeline.deliver('report', input, (rows) => console.table(rows), { batchSize: 3 });
} finally {
  await rm(directory, { recursive: true, force: true });
}
