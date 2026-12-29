import { Pipeline, fromFlinkChangelog, type FlinkChange } from 'lakeflow-typescript';

interface Totals {
  region: string;
  total: bigint | null;
}

const changes: readonly FlinkChange<Totals>[] = [{ kind: 'insert', row: { region: 'west', total: 12n } }];
const source = fromFlinkChangelog({
  id: 'totals',
  keys: ['region'],
  async read(offset) {
    const start: bigint = offset;
    return { offset: start, changes, hasMore: false };
  },
});
const pipeline = new Pipeline('report');
const totals = pipeline.incrementalView('totals', source);
const result: bigint | null = pipeline.read(totals)[0]!.total;
// @ts-expect-error The changelog envelope is consumed by the adapter.
pipeline.read(totals)[0]!.kind;
// @ts-expect-error Offsets retain arbitrary precision.
source.poll(31);
fromFlinkChangelog({
  id: 'totals',
  // @ts-expect-error Keys must exist on the Flink result row.
  keys: ['missing'],
  read: (offset) => ({ offset, changes }),
});
