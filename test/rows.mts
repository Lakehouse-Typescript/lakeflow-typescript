import { Pipeline, fromRows } from 'lakeflow-typescript';

const flow = new Pipeline('types');
const orders = flow.connect('orders', fromRows([{ id: 1n }]));
const rows: Iterable<{ id: bigint }> = flow.rows(orders, { batchSize: 1 });
const named: Iterable<object> = flow.rows('orders');
// @ts-expect-error The row iterator yields individual orders.
const batches: Iterable<{ id: bigint }[]> = flow.rows(orders);
void [rows, named, batches];
