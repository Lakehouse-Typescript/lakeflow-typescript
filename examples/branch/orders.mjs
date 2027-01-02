// After building, run `node examples/branch/orders.mjs` from the repository root.

import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createTable, openTable, s } from 'delta-typescript';
import { defineSchema, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { Lakebranch } from 'lakeflow/branch';

const root = await mkdtemp(join(tmpdir(), 'order-review-'));
try {
  const orders = join(root, 'orders');
  const stores = join(root, 'stores');
  await createTable(orders, s.struct({ id: s.long(), store: s.string() }), {
    rows: [{ id: 1n, store: 'Berlin' }],
    changeDataFeed: true,
  });
  await (
    await LocalTable.create(stores, defineSchema([required('city', 'string')]))
  ).append([{ city: 'Berlin' }]);
  const lake = new Lakebranch(join(root, 'reviews'));
  const branch = await lake.create('oslo-launch', {
    stores: { format: 'iceberg', path: stores },
    orders: { format: 'delta', path: orders },
  });
  await branch.append('stores', [{ city: 'Oslo' }]);
  await branch.append('orders', [{ id: 2n, store: 'Oslo' }]);
  const review = await branch.check(async ({ read }) => {
    const cities = new Set((await read('stores')).map((row) => row.city));
    for (const { store } of await read('orders')) {
      assert.ok(cities.has(store), 'Choose an existing store');
    }
  });
  assert.ok(review.ok);
  console.log('Orders on main before merge', (await (await openTable(orders)).read()).length);
  console.log('Orders in review', (await branch.read('orders')).length);
  const result = await branch.merge({ revision: review.revision, allowPartial: true });
  console.log('Published', result.published.join(', '));
  assert.equal(
    (await LocalTable.open(stores)).currentSnapshot()['snapshot-id'],
    review.changes.find((change) => change.table === 'stores').head,
  );
  assert.equal((await (await openTable(orders)).read()).length, 2);
  await branch.drop();
} finally {
  await rm(root, { recursive: true, force: true });
}
