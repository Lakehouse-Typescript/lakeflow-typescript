import assert from 'node:assert/strict';
import { test } from 'node:test';
import { buildLanceIndex, prepareSearch, search } from 'lakeflow/search';

const hi = 9007199254740993n,
  top = (1n << 63n) - 1n;
const schema = [
  { id: 21, name: 'id', logicalType: 'int64', parentId: -1 },
  { id: 29, name: 'payload', logicalType: 'string', parentId: -1 },
  { id: 42, name: 'embedding', logicalType: 'fixed_size_list:float:2', parentId: -1 },
  { id: 43, name: 'id', logicalType: 'int32', parentId: 51 },
];
const rows = [
  [hi, null],
  [-1n, [1, 0]],
  [hi + 1n, [3, 4]],
  [top, [2, 0]],
];
function dataset(data = rows) {
  return {
    version: 8n,
    schema,
    scans: 0,
    closed: 0,
    takes: [],
    async *scanBatchesWithRowIndices(fields, { batchSize }) {
      this.scans++;
      assert.deepEqual(fields, [21, 42]);
      assert.equal(batchSize, 2);
      try {
        for (let i = 0; i < data.length; i += 2) {
          const chunk = data.slice(i, i + 2);
          const batch = {
            numRows: chunk.length,
            chunk,
            getChild(name) {
              assert.equal(name, 'id');
              return { get: (r) => chunk[r][0] };
            },
          };
          yield { batch, rowIndices: chunk.map((_, j) => BigInt(i + j)) };
        }
      } finally {
        this.closed++;
      }
    },
    async take(indices, fields) {
      this.takes.push({ indices, fields });
      return indices.map((i) => data[Number(i)][0]);
    },
  };
}
class Signed {
  vectors = [];
  constructor(d, metric) {
    assert.equal(d, 2);
    this.metric = metric;
  }
  get ntotal() {
    return this.vectors.length;
  }
  addArrow(batch, options) {
    assert.deepEqual(options, { id: 'id', vector: 'embedding', nulls: 'skip' });
    this.vectors.push(...batch.chunk.filter(([, v]) => v));
  }
  search([x, y], k, { filter }) {
    const lower = this.metric === 'l2';
    const results = this.vectors
      .filter(([id]) => !filter || filter(id))
      .map(([id, [a, b]]) => ({ id, score: lower ? (a - x) ** 2 + (b - y) ** 2 : a * x + b * y }))
      .sort((a, b) => (lower ? a.score - b.score : b.score - a.score));
    const labels = new BigInt64Array(k).fill(-1n),
      distances = new Float64Array(k).fill(Infinity),
      valid = new Uint8Array(k);
    for (const [i, { id, score }] of results.slice(0, k).entries()) {
      labels[i] = id;
      distances[i] = score;
      valid[i] = 1;
    }
    return { labels, distances, valid };
  }
}
const options = { id: 'id', vector: 'embedding', batchSize: 2, IndexFlat64: Signed };
test('projected vector search keeps signed IDs, filters before ranking, and hydrates only the requested page', async () => {
  const ds = dataset(),
    index = await buildLanceIndex(ds, options);
  assert.deepEqual([index.snapshot, index.size, index.vectors, index.dimensions], [8n, 4, 3, 2]);
  const q = Float32Array.of(1, 0);
  const retriever = index.retriever(q);
  q.fill(99);
  const saved = await prepareSearch([retriever], { snapshot: 8n, method: 'relative', explain: true });
  const first = saved.page({ limit: 2 });
  assert.deepEqual(
    first.hits.map((hit) => hit.id),
    [-1n, top],
  );
  assert.deepEqual(
    first.hits.map((hit) => hit.contributions[0].score),
    [0, 1],
  );
  assert.deepEqual(ds.takes, []);
  assert.deepEqual(await index.take(first, ['payload']), [-1n, top]);
  assert.deepEqual(ds.takes, [{ indices: [1n, 3n], fields: [29] }]);
  const left = index.retriever([1, 0], { filter: (id) => id === -1n });
  assert.deepEqual(
    (await search([left], { snapshot: 8n })).hits.map((h) => h.id),
    [-1n],
  );
  const right = index.retriever([1, 0], { filter: (id) => id === hi + 1n });
  assert.deepEqual(
    (await search([right], { snapshot: 8n, candidates: 1, limit: 1 })).hits.map((h) => h.id),
    [hi + 1n],
  );
  assert.equal(ds.scans, 1);
  assert.equal(ds.closed, 1);
});
test('fusion with a text-only document keeps missing embeddings in the hydration map', async () => {
  const ds = dataset();
  const idx = await buildLanceIndex(ds, { ...options, snapshot: 'docs:8', metric: 'ip' });
  const source = idx.retriever([1, 0]);
  const text = { name: 'lexical', search: ({ snapshot }) => ({ snapshot, hits: [{ id: hi, score: 10 }] }) };
  const page = await search([source, text], { snapshot: 'docs:8', method: 'relative', limit: 4 });
  assert.equal(page.hits[0].id, hi);
  assert.equal(page.hits[1].id, hi + 1n);
  assert.deepEqual(await idx.take(page, ['payload', 'id']), [hi, hi + 1n, top, -1n]);
  assert.equal(await idx.take({ snapshot: 'docs:8', hits: [] }, ['id']).then((b) => b.length), 0);
  assert.deepEqual(ds.takes[0].fields, [29, 21]);
});
test('rejects stale requests, malformed IDs, unknown fields and query shape errors before payload reads', async () => {
  const ds = dataset();
  const idx = await buildLanceIndex(ds, options);
  assert.throws(() => idx.retriever([1, 2, 3, 4]), /dimension/);
  assert.throws(() => idx.retriever([1, 1e45]), /finite/);
  await assert.rejects(search([idx.retriever([0, 1])], { snapshot: 7n }), /mismatch/);
  await assert.rejects(idx.take({ snapshot: 7n, hits: [] }, ['id']), /mismatch/);
  await assert.rejects(idx.take({ snapshot: 8n, hits: [{ id: 55n }] }, ['id']), /Unknown/);
  await assert.rejects(idx.take({ snapshot: 8n, hits: [] }, ['missing']), /field/);
  const signal = AbortSignal.abort(new Error('cancel'));
  await assert.rejects(idx.take({ snapshot: 8n, hits: [] }, ['id'], { signal }), /cancel/);
  await assert.rejects(buildLanceIndex(ds, { ...options, signal }), /cancel/);
  assert.equal(ds.takes.length, 0);
  assert.equal(ds.scans, 1);
  ds.version++;
  await assert.rejects(search([idx.retriever([0, 1])], { snapshot: 8n }), /mismatch/);
  for (const bad of [hi, null, 1, top + 1n]) {
    const source = dataset([...rows, [bad, null]]);
    await assert.rejects(buildLanceIndex(source, options), /Duplicate|int64/);
    assert.equal(source.closed, 1);
  }
});
test('typed empty scans keep their vector dimensions and yield a zero-row page', async () => {
  const index = await buildLanceIndex(dataset([]), options);
  assert.equal(index.dimensions, 2);
  assert.equal((await search([index.retriever([1, 0])], { snapshot: 8n })).total, 0);
});
