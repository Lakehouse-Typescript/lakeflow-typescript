// After building, run `node examples/search/demo.mjs` from the repository root.

import { fuse } from 'lakeflow/search';
const snapshot = 'deliveries-v7';
const id = 9007199254740993n;
const result = fuse(
  [
    {
      name: 'description',
      snapshot,
      hits: [
        { id, score: 12 },
        { id: id + 1n, score: 5 },
      ],
    },
    {
      name: 'image',
      snapshot,
      hits: [
        { id: id + 2n, score: 0.98 },
        { id, score: 0.91 },
      ],
    },
  ],
  { limit: 2, explain: true },
);
for (const hit of result.hits) {
  console.log(String(hit.id), hit.score.toFixed(6), hit.contributions.map((c) => c.source).join(' + '));
}
