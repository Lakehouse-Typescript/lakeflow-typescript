import { join } from 'node:path';
import { openTable } from 'delta-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { Pipeline } from 'lakeflow-typescript';
import { deltaChanges, mergeDelta } from 'lakeflow-typescript/delta';
import { icebergChanges, mergeIceberg } from 'lakeflow-typescript/iceberg';

const [root, source, phase] = process.argv.slice(2);
const keys = ['id'];
const input = join(root, 'source');
const output = join(root, 'output');
const pipeline = new Pipeline('worker', { checkpoint: join(root, 'state.sqlite') });
const stream = pipeline.connect(
  'source',
  source === 'delta' ? deltaChanges(input, { keys }) : icebergChanges(input, { keys }),
);
if (phase === 'ingest') {
  await pipeline.run();
} else {
  const count = await pipeline.deliver('target', stream, async (rows) => {
    if (source === 'delta') await mergeIceberg(await LocalTable.open(output), rows, keys);
    else await mergeDelta(await openTable(output), rows, keys);
    // Simulate a process loss between the destination commit and its local acknowledgement.
    if (phase === 'interrupt') process.exit(42);
  });
  console.log(count);
}
