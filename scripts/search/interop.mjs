import assert from 'node:assert/strict';
import { fuse, prepareFusion } from 'lakeflow/search';
import { buildHybridIndex } from 'lakeflow/search/local';
import { openDatabase } from 'qdrant-typescript';

const maximum = (1n << 63n) - 1n;
const input = Array.from({ length: 257 }, (_, i) => ({
  id: maximum - BigInt(i),
  text: i === 256 ? 'cold sensor alert' : 'cold sensor',
  vector: [257 - i, i],
}));
const index = await buildHybridIndex(input, { snapshot: 'night' });
const first = index.search({ text: 'alert', vector: [0, 1] }, { limit: 7 });
assert.equal(first.hits[0].id, maximum - 256n);
assert.equal(first.hits[0].matches, 2);
assert.equal(index.size, 257);
assert.equal(index.get(maximum - 256n).text, 'cold sensor alert');
input[256].text = 'edited';
input[256].vector[1] = -3000;
assert.deepEqual(index.search({ text: 'alert', vector: [0, 1] }, { limit: 7 }), first);
const last = index.search(
  { text: 'cold', vector: [1, 0] },
  { limit: 1, candidates: 1, filter: (id) => id === maximum - 256n },
);
assert.equal(last.hits[0].matches, 2);
assert.equal(last.hits[0].id, maximum - 256n);
assert.throws(() => index.search({ text: 'cold' }, { snapshot: 'tomorrow' }), /mismatch/);
assert.throws(() => index.search({ vector: [0, 0] }), /nonzero/);
assert.throws(() => index.search({ vector: [1] }), /dimensions/);
assert.throws(() => index.search({ vector: [1, 0, 1, 0] }), /dimensions/);
const disjoint = { text: 'alert', vector: [1, 0] };
const head = index.search(disjoint, { limit: 1, candidates: 1 });
assert.equal(head.total, 2);
assert.equal(head.nextOffset, 1);
const tail = index.search(disjoint, { offset: head.nextOffset, limit: 1, candidates: 1 });
assert.deepEqual([head.hits[0].id, tail.hits[0].id], [maximum - 256n, maximum]);
assert.equal(tail.nextOffset, null);
const full = index.search({ text: 'cold', vector: [0, 1] }, { limit: 257, candidates: 257 });
const paged = [];
for (let offset = 0; offset !== null;) {
  const result = index.search({ text: 'cold', vector: [0, 1] }, { offset, limit: 11, candidates: 270 });
  paged.push(...result.hits);
  offset = result.nextOffset;
}
assert.deepEqual(paged, full.hits);
console.log('Lucene + FAISS verified', full.total, 'documents and', paged.length, 'paged hits');

const db = openDatabase();
try {
  db.createCollection('vectors', { vectors: { size: 2, distance: 'Dot' } });
  const points = Array.from({ length: 71 }, (_, i) => ({
    id: maximum - BigInt(i),
    vector: [i, 3 + (i % 17)],
  }));
  db.upsert('vectors', { points });
  for (const [method, query] of [
    ['qdrant-rrf', { rrf: { k: 2, weights: [1, 2] } }],
    ['dbsf', { dbsf: { weights: [1, 2] } }],
  ]) {
    const prefetch = [
      { query: [1, 2], limit: 56 },
      { query: [-1, 5], limit: 56 },
    ];
    const sources = prefetch.map((q, i) => ({
      name: String(i),
      snapshot: 4n,
      weight: i + 1,
      hits: db.query('vectors', q).points,
    }));
    const actual = fuse(sources, { method, limit: 100 });
    const pages = prepareFusion(sources, { method });
    const paged = [];
    for (let offset = 0; offset !== null;) {
      const page = pages.page({ offset, limit: 9 });
      paged.push(...page.hits);
      offset = page.nextOffset;
    }
    assert.deepEqual(paged, actual.hits);
    const expected = db.query('vectors', { prefetch, query, limit: 100 }).points;
    assert.equal(actual.hits.length, expected.length);
    const scores = new Map(expected.map((p) => [p.id, p.score]));
    for (const hit of actual.hits) {
      assert.ok(Math.abs(scores.get(hit.id) - hit.score) < 1e-6);
    }
    console.log(method, 'agrees with Qdrant on', expected.length, 'scores');
  }
} finally {
  db.close();
}
