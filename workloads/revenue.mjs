import assert from 'node:assert/strict';
import { field, schema, tableFromIPC, tableFromRows, tableToIPC } from 'arrow-typescript';
import { DuckDB } from 'duckdb-typescript';
import { fromQueryResult } from 'pandas-typescript';
import { readParquet, writeParquet } from 'parquet-typescript';

const orderSchema = [
  { name: 'id', type: 'long', required: true },
  { name: 'depot', type: 'string', required: true },
  { name: 'qty', type: 'int' },
  { name: 'sku', type: 'string', required: true },
];
const saleSchema = schema([
  field('id', 'int64', false),
  field('depot', 'utf8', false),
  field('qty', 'int32', false),
  field('sku', 'utf8', false),
]);

export function prepare(size) {
  const depots = ['York', 'München', '東京'];
  const prices = Array.from({ length: 47 }, (_, i) => ({ sku: `p${i}`, cents: 199 + i * 17 }));
  const orders = Array.from({ length: size }, (_, i) => ({
    id: 9007199254740993n + BigInt(i),
    depot: depots[i % depots.length],
    qty: i % 11 === 0 ? null : (i % 23) - 5,
    sku: prices[i % prices.length].sku,
  }));

  // Missing quantities are pending, negative quantities are returns.
  const accepted = [];
  const totals = new Map();
  const lookup = new Map(prices.map(({ sku, cents }) => [sku, cents]));
  for (const order of orders) {
    if (order.qty === null) {
      continue;
    }
    accepted.push({ ...order });
    const { depot, id, qty, sku } = order;
    const total = totals.get(depot) ?? { depot, orders: 0, net: 0, last_id: id };
    total.orders++;
    total.net += qty * lookup.get(sku);
    if (id > total.last_id) {
      total.last_id = id;
    }
    totals.set(depot, total);
  }
  const expected = [...totals.keys()].sort().map((depot) => totals.get(depot));

  return {
    async run({ stage }) {
      const bytes = await stage('Write Parquet', () =>
        writeParquet(orderSchema, orders, { pageRowLimit: 257 }),
      );
      const rows = await stage('Filter Parquet', () =>
        readParquet(bytes, { filter: { column: 'qty', op: 'not-null' } }),
      );
      const ipc = await stage('Encode Arrow IPC', () => tableToIPC(tableFromRows(rows, saleSchema)));
      const result = await stage('Join prices and aggregate', async () => {
        const db = await DuckDB.open();
        try {
          await db.registerArrow('sales', ipc);
          await db.register('prices', prices);
          return await db.query(`
						SELECT depot, count(*) AS orders, sum(qty * cents) AS net, max(id) AS last_id
						FROM sales JOIN prices ON sales.sku = prices.sku
						GROUP BY depot
					`);
        } finally {
          await db.close();
        }
      });
      const report = await stage('Sort DataFrame', () =>
        fromQueryResult(result).sortValues('depot').toRecords(),
      );
      return { report, ipc, parquetBytes: bytes.byteLength };
    },
    verify({ report, ipc, parquetBytes }) {
      const table = tableFromIPC(ipc);
      assert.equal(table.numRows, accepted.length);
      let i = 0;
      for (const row of table) {
        assert.deepEqual(row, accepted[i], `Filtered order ${i}`);
        i++;
      }
      assert.equal(i, accepted.length);
      assert.deepEqual(report, expected);
      return {
        accepted: i,
        pending: size - i,
        depots: report.length,
        netCents: report.reduce((sum, row) => sum + row.net, 0),
        parquetBytes,
        arrowBytes: ipc.byteLength,
      };
    },
  };
}
