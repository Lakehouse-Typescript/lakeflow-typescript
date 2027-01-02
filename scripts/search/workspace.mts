import { IndexWriter } from 'lucene-typescript';
import { IndexFlatCosine } from 'faiss-typescript';
import { buildHybridIndex } from 'lakeflow/search/local';
const index = await buildHybridIndex([{ id: 1n, text: 'sample', vector: [1] }], {
  snapshot: 7n,
  engines: { IndexWriter, IndexFlatCosine },
});
const id: bigint | undefined = index.search({ text: 'sample', vector: [1] }).hits[0]?.id;
if (id !== 1n) {
  throw new Error('Expected an exact document ID');
}
import { sync } from 'lakeflow/search';
const incremental = await sync({
  checkpoint: 'index.db',
  source: {
    id: 'feed',
    snapshot: (cursor: bigint) => String(cursor),
    read: (_cursor: bigint | undefined) => ({
      rows: [{ id: 9007199254740993n, title: 'sample', _commit_version: 1n, _change_type: 'insert' }],
      cursor: 1n,
    }),
  },
  id: (row) => row.id,
  text: (row) => row.title,
  vector: async (row) => [row.title.length],
});
const exact: bigint | undefined = incremental.search({ text: 'sample' }).hits[0]?.id;
if (exact !== 9007199254740993n) {
  throw new Error('Expected a wide ID');
}
