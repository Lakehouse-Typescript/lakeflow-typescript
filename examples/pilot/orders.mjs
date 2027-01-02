// After building, run `node examples/pilot/orders.mjs` from the repository root.

import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createTable, s } from 'delta-typescript';
import { defineSchema, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { planMaintenance, applyMaintenance } from 'lakeflow/pilot';

const root = await mkdtemp(join(tmpdir(), 'lakepilot-'));
try {
  for (const format of ['iceberg', 'delta']) {
    const path = join(root, format);
    let orders =
      format === 'iceberg'
        ? await LocalTable.create(path, defineSchema([required('id', 'int')]))
        : await createTable(path, s.struct({ id: s.integer() }));
    for (const id of [4, 1, 3, 2]) {
      orders = await orders.append([{ id }]);
    }
    const plan = await planMaintenance({ format, path }, { minFiles: 3 });
    assert.equal(plan.actions[0].kind, 'compact');
    console.log(format, plan.actions[0].reason);
    const { before, after } = await applyMaintenance(plan, { action: 'compact' });
    assert.equal(after.files, 1);
    console.log(`${before.files} files → ${after.files} file`);
  }
} finally {
  await rm(root, { recursive: true, force: true });
}
