import assert from 'node:assert/strict';
import { join } from 'node:path';
import test from 'node:test';
import { Pipeline, fromRows } from 'lakeflow-typescript';
import { temporary } from './temp.mjs';

test('row iterators preserve paged limits, record shapes and checkpoint consistency', async (t) => {
  const pipeline = new Pipeline('rows', { checkpoint: join(temporary(t), 'db') });
  const input = [{ id: 1n }, { id: 2n }, { id: 9007199254740993n }, { id: 4n }];
  const source = pipeline.connect('orders', fromRows(input));
  await pipeline.run();
  const options = { offset: 1, limit: 2, batchSize: 1 };
  assert.deepEqual([...pipeline.rows('orders', options)], input.slice(1, 3));
  assert.deepEqual([...pipeline.rows(source, { limit: 0 })], []);
  assert.throws(() => [...pipeline.rows(source, { offset: -1 })], /nonnegative/);
  assert.throws(() => [...pipeline.rows(source, { batchSize: 0 })], /positive/);
  const records = pipeline.rows(source, options);
  records.next().value.id = 99n;
  assert.equal(pipeline.read(source)[1].id, 2n);
  input.push({ id: 5n });
  await pipeline.run();
  assert.throws(() => records.next(), /Checkpoint changed/);
  assert.deepEqual([...pipeline.rows(source)], input);
});
