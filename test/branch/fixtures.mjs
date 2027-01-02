import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createTable, openTable, s } from 'delta-typescript';
import { defineSchema, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { Lakebranch } from 'lakeflow/branch';

export const schema = defineSchema([required('id', 'long'), required('region', 'string')]);
export const deltaSchema = s.struct({ id: s.long(), region: s.string() });
export const a = { id: 9007199254740993n, region: 'east' };
export const b = { id: 2n, region: 'west' };
export const c = { id: 3n, region: 'nord' };
export async function root(t) {
  const folder = await mkdtemp(join(tmpdir(), 'lakebranch-test-'));
  t.after(() => rm(folder, { recursive: true, force: true }));
  return folder;
}
export async function fixture(t, { empty = false, formatVersion = 2 } = {}) {
  const folder = await root(t);
  const work = join(folder, 'review');
  const delta = join(folder, 'delta');
  const ice = join(folder, 'ice');
  const table = await LocalTable.create(ice, schema, { formatVersion });
  if (!empty) {
    await table.append([a]);
  }
  await createTable(delta, deltaSchema, {
    rows: empty ? [] : [a],
    partitionBy: ['region'],
    changeDataFeed: true,
  });
  const sources = { orders: { format: 'delta', path: delta }, stores: { format: 'iceberg', path: ice } };
  const lake = new Lakebranch(work);
  return {
    folder,
    work,
    delta,
    ice,
    sources,
    lake,
    mainDelta: async () => (await openTable(delta)).read(),
    mainIce: async () => Array.fromAsync((await LocalTable.open(ice)).scan()),
  };
}
