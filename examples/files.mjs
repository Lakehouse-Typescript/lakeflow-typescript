import { Pipeline, expect, jsonFiles } from 'lakeflow-typescript';

const pipeline = new Pipeline('orders', { checkpoint: '.lakeflow/orders.sqlite' });
const bronze = pipeline.connect('bronze', jsonFiles('inbox'));
const silver = pipeline.streamingTable('silver', bronze, (rows) => rows, {
  expectations: [
    expect('positive_amount', (row) => Number.isSafeInteger(row.cents) && row.cents > 0, 'drop'),
  ],
});
pipeline.materializedView('gold', [silver], (rows) => [
  { orders: rows.length, cents: rows.reduce((sum, row) => sum + row.cents, 0) },
]);
export default pipeline;
