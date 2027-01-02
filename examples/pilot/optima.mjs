import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { defineSchema, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { fromOptima, planMaintenance } from 'lakeflow/pilot';

// Pass a local Optima entry point or use the installed package.
const { Optima } = await import(process.argv[2] ?? 'optima-typescript');
const db = new Optima();
const path = await mkdtemp(join(tmpdir(), 'lakepilot-optima-'));
try {
  let table = await LocalTable.create(path, defineSchema([required('id', 'int')]));
  for (const id of [1, 2, 3, 4, 5]) {
    table = await table.append([{ id }, { id: id + 5 }, { id: id + 10 }]);
  }
  await db.registerIceberg('orders', path);
  for (const id of [6, 7, 8, 9]) {
    await db.query('SELECT id FROM orders WHERE id = $1', [id]);
  }
  const workload = fromOptima(db, 'orders');
  const plan = await planMaintenance({ format: 'iceberg', path }, { workload });
  console.log(workload, plan.actions);
} finally {
  await db.close();
  await rm(path, { recursive: true, force: true });
}
