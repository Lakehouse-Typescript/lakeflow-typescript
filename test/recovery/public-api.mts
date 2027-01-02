import { Pipeline, fromRows } from 'lakeflow';
import { publication } from 'lakeflow/recovery';
import { deltaDestination } from 'lakeflow/delta';
import { icebergDestination } from 'lakeflow/iceberg';
import { FoundationDBStore, type TransactionalDatabase } from 'lakeflow/coordination';
import { checkRegister } from 'lakeflow/verification';
import { simulateCheckpoints } from 'lakeflow/simulation';

export async function run(db: TransactionalDatabase) {
  const pipeline = new Pipeline('orders');
  const keys = ['id'];
  const source = pipeline.connect('in', fromRows([{ id: 1n, _change_type: 'insert', _commit_version: 1n }]));
  const targets = [await deltaDestination('delta', keys), await icebergDestination('ice', keys)];
  const job = publication(pipeline, source, {
    targets,
    expected: source,
    name: 'deliver',
    store: new FoundationDBStore(db),
    compare: { keys, columns: ['id'] },
  });
  const status = await job.status();
  const delivery: 'pending' | 'delivered' | 'idle' = status.delivery;
  const verification: 'matched' | 'mismatch' | 'waiting' = (await job.verify()).verification;
  const result = checkRegister((await simulateCheckpoints()).history);
  return { delivery, verification, result };
}
