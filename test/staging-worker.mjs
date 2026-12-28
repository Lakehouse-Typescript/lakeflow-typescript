import { Pipeline } from 'lakeflow-typescript';
import { sharedDeltaChanges } from 'lakeflow-typescript/sharing';
import { icebergChanges } from 'lakeflow-typescript/iceberg';

const [checkpoint, format, phase, size] = process.argv.slice(2);
const total = Number(size);
async function* source() {
  for (let id = 0; id < total; id++) {
    if (phase === 'interrupt' && id === Math.floor(total / 2)) process.exit(42);
    if (phase === 'cached') throw new Error('complete staging range should be reused');
    yield { id, payload: 'x'.repeat(140) + id };
  }
}
const options = { keys: ['id'], batchSize: 128 };
const snapshot = { 'snapshot-id': 11n, 'sequence-number': 3n, 'timestamp-ms': 101n };
const iceberg = {
  catalogId: 'fixture',
  table: { namespace: ['shop'], name: 'orders' },
  catalog: {
    async openTable() {
      return {
        uuid: () => 'orders',
        currentSnapshot: () => snapshot,
        metadata: { 'format-version': 2, snapshots: [snapshot] },
        schema: { fields: [{ name: 'id' }, { name: 'payload' }] },
        scan: source,
      };
    },
  },
};
const shared = {
  getTable: async () => ({ id: 'orders' }),
  getTableVersion: async () => 0,
  async *changes() {
    for await (const row of source())
      yield { ...row, _change_type: 'insert', _commit_version: 0n, _commit_timestamp: new Date(101) };
  },
};
const input =
  format === 'iceberg'
    ? icebergChanges(iceberg, { ...options, initial: 'snapshot' })
    : sharedDeltaChanges(shared, { share: 's', schema: 'shop', name: 'orders' }, options);
const pipeline = new Pipeline('resume', { checkpoint });
const stream = pipeline.connect('feed', input);
pipeline.autoCdc('current', stream, { keys: ['id'], sequenceBy: (row) => row._commit_version });
pipeline.aggregate('count', stream, { count: 0 }, ({ count }) => {
  if (phase === 'reject') throw new Error('stop before publication');
  return { count: count + 1 };
});
const result = await pipeline.run();
console.log(JSON.stringify(result.metrics.map((metric) => metric.written)));
