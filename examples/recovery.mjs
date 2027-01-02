import { resolve } from 'node:path';
import { Pipeline, fromRows } from 'lakeflow';
import { publication as publish } from 'lakeflow/recovery';
import { publishFile } from 'lakeflow/checkpoints';
import { readFile } from 'node:fs/promises';
import { createHash } from 'node:crypto';
import { defineRecord } from 'lakeflow/types';

const codec = defineRecord([
  { name: 'id', type: 'int64' },
  { name: 'cents', type: 'int32' },
]);
const pipeline = new Pipeline('orders', { checkpoint: resolve('orders.sqlite') });
const orders = pipeline.connect(
  'incoming',
  fromRows([
    { id: 9007199254740993n, cents: 100 },
    { id: 42n, cents: 200 },
  ]),
);

function archive(name) {
  const path = resolve(name + '.ndjson');
  return {
    name: path,
    async write(rows, delivery) {
      const file = await publishFile(path, delivery, rows.map(codec.stringify).join('\n'));
      return file.receipt;
    },
    async read() {
      const text = await readFile(path, 'utf8');
      return {
        snapshot: createHash('sha256').update(text).digest('hex'),
        rows: text.split('\n').map((line) => codec.parse(line)),
      };
    },
  };
}

// A single immutable batch with two independently readable copies.
export const publication = publish(pipeline, orders, {
  name: 'orders-export',
  store: resolve('receipts.sqlite'),
  targets: [archive('east'), archive('west')],
  expected: orders,
  compare: { keys: ['id'] },
});
export default pipeline;
