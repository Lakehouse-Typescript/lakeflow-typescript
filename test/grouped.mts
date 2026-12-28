import { Pipeline, fromRows } from 'lakeflow-typescript';

const p = new Pipeline('types');
const input = p.connect('events', fromRows([{ region: 'east', store: 1, cents: 10n }]));
const byStore = p.aggregateByKey('by_store', input, ['region', 'store'], { sum: 0n }, (acc, row) => ({
  sum: acc.sum + row.cents,
}));
const row = p.read(byStore)[0]!;
const total: bigint = row.sum;
const region: string = row.region;
const store: number = row.store;
// @ts-expect-error Only key fields and the accumulator appear in the output.
row.cents;
// @ts-expect-error Keys refer to input columns.
p.aggregateByKey('bad_keys', input, ['missing'], {}, (acc) => acc);
// @ts-expect-error A keyed result is a changing table.
p.aggregateByKey('bad_source', byStore, ['store'], {}, (acc) => acc);
