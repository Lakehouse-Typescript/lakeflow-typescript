import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { field, list, schema, tableFromRows } from 'arrow-typescript';
import { createLanceDataset } from 'lance-typescript';
import { NodeLanceStorage } from 'lance-typescript/node';
import { buildLanceIndex, prepareSearch } from 'lakeflow/search';

const path = await mkdtemp(join(tmpdir(), 'delivery-search-'));
try {
  const rows = tableFromRows(
    [
      { id: -1n, title: 'Cold sensor alert', embedding: [1, 0] },
      { id: 9007199254740993n, title: 'Sensor manual', embedding: null },
      { id: 9007199254740994n, title: 'Refrigerated parcel', embedding: [0.9, 0.1] },
    ],
    schema([field('id', 'int64', false), field('title', 'utf8'), field('embedding', list('float32', false))]),
  );
  const dataset = await createLanceDataset(new NodeLanceStorage(path), rows, {
    vectorDimensions: { embedding: 2 },
  });
  const index = await buildLanceIndex(dataset, { id: 'id', vector: 'embedding' });
  const text = {
    name: 'text',
    async search({ limit, signal }) {
      // The first two fields of this dataset are the ID and title.
      const batch = await dataset.searchFts(
        1,
        { match: { terms: 'sensor' } },
        { fieldIds: [0], k: limit, signal },
      );
      return {
        snapshot: dataset.version,
        hits: batch.toArray().map((row) => ({ id: row.id, score: row._score })),
      };
    },
  };
  const results = await prepareSearch([text, index.retriever([1, 0])], { snapshot: index.snapshot });
  for (let offset = 0; offset < results.total; offset += 2) {
    const page = results.page({ offset, limit: 2 });
    const batch = await index.take(page, ['id', 'title']);
    console.log(batch.toArray());
  }
} finally {
  await rm(path, { recursive: true, force: true });
}
