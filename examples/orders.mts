import { Pipeline, expect, fromRows, runJob } from 'lakeflow-typescript';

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
const sales = pipeline.materializedView('gold', [clean], (rows) => {
  const totals = new Map<string, number>();
  for (const { region, cents } of rows) totals.set(region, (totals.get(region) ?? 0) + cents);
  return Array.from(totals, ([region, cents]) => ({ region, cents }));
});

await pipeline.run();
input.push({ region: 'west', cents: 300 });
const result = await runJob([
  { name: 'refresh', run: () => pipeline.run(), retries: 1 },
  { name: 'report', dependsOn: ['refresh'], run: () => console.table(pipeline.read(sales)) },
]);
if (result.status === 'failed') throw result.tasks.get('refresh')?.error ?? result.tasks.get('report')?.error;
