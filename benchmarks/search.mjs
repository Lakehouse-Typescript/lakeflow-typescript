import assert from 'node:assert/strict';
import { fuse } from 'lakeflow/search';

const n = Number(process.argv[2] ?? 50000);
assert.ok(Number.isSafeInteger(n) && n >= 100 && n <= 1000000);
const ids = Array.from({ length: n }, (_, i) => 9007199254740992n + BigInt(i));
let seed = 42;
const random = () => (seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0);
const lists = Array.from({ length: 3 }, (_, source) => {
  const copy = ids.slice();
  for (let i = n - 1; i > 0; i--) {
    const j = random() % (i + 1);
    [copy[i], copy[j]] = [copy[j], copy[i]];
  }
  return { snapshot: 'sample', name: String(source), hits: copy.map((id, i) => ({ id, score: n - i })) };
});
const measurements = { page: [], full: [] };
for (let i = 0; i < 9; i++) {
  const results = {};
  for (const key of i % 2 ? ['page', 'full'] : ['full', 'page']) {
    const t = performance.now();
    results[key] = fuse(lists, { limit: key === 'full' ? n : 10 });
    if (i >= 2) {
      measurements[key].push(performance.now() - t);
    }
  }
  assert.deepEqual(results.full.hits.slice(0, 10), results.page.hits);
  assert.equal(results.page.total, n);
}
const median = (times) => times.sort((a, b) => a - b)[Math.floor(times.length / 2)].toFixed(2);
console.log('Three ranked lists of', n, 'IDs. Median over seven runs');
console.log('First 10 hits', median(measurements.page), 'ms. Full list', median(measurements.full), 'ms.');
