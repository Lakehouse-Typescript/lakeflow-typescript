// Run `npm run demo` from the repository root.

import { Pipeline, expect, fromRows, runJob } from 'lakeflow';

const input = [
  { region: 'west', cents: 1500 },
  { region: 'east', cents: 900 },
  { region: 'west', cents: -100 },
];
const pipeline = new Pipeline('orders');
const raw = pipeline.connect('bronze', fromRows(input));
const clean = pipeline.streamingTable('silver', raw, (rows) => rows, {
  expectations: [expect<(typeof input)[number]>('positive_amount', (row) => row.cents > 0, 'drop')],
});
const sales = pipeline.aggregateByKey('gold', clean, ['region'], { cents: 0 }, (total, order) => ({
  cents: total.cents + order.cents,
}));

await pipeline.run();
input.push({ region: 'west', cents: 300 });
const result = await runJob([
  { name: 'refresh', run: () => pipeline.run(), retries: 1 },
  { name: 'report', dependsOn: ['refresh'], run: () => console.table(pipeline.read(sales)) },
]);
if (result.status === 'failed') throw result.tasks.get('refresh')?.error ?? result.tasks.get('report')?.error;
