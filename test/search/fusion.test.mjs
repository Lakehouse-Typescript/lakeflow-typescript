import test from 'node:test';
import assert from 'node:assert/strict';
import { fuse, prepareFusion, prepareSearch, search } from 'lakeflow/search';

const rank = (ids, name = 'text', options = {}) => ({
  name,
  snapshot: 'daily',
  hits: ids.map((id, i) => ({ id, score: 100 - i })),
  ...options,
});
const scored = (scores, name = 'text', options = {}) => ({
  name,
  snapshot: 'daily',
  hits: scores.map((score, id) => ({ id, score })),
  ...options,
});
const ids = (page) => page.hits.map((h) => h.id);
const close = (x, y) =>
  assert.ok(Math.abs(x - y) <= 1e-12 * Math.max(1, Math.abs(y)), String(x) + ' differs from ' + String(y));

test('rank fusion follows one-based RRF and explains each contribution', () => {
  const left = rank([500n, 23n, 4n]),
    right = rank([23n, 7n, 500n], 'dense', { weight: 2 });
  const out = fuse([left, right], { k: 5, explain: true });
  assert.deepEqual(ids(out), [23n, 500n, 7n, 4n]);
  close(out.hits[0].score, 1 / 7 + 2 / 6);
  assert.deepEqual(out.hits[0].contributions, [
    { source: 'text', score: 99, rank: 2, weight: 1, contribution: 1 / 7 },
    { source: 'dense', score: 100, rank: 1, weight: 2, contribution: 2 / 6 },
  ]);
  assert.equal(out.hits[0].matches, 2);
  assert.deepEqual(ids(fuse([left, right], { minSources: 2 })), [23n, 500n]);
  assert.deepEqual(ids(fuse([left, right], { k: 5, minScore: 0.45 })), [23n]);
  assert.equal('contributions' in fuse([left]).hits[0], false);
});

test('Qdrant weighting uses a zero-based rank constant', () => {
  const out = fuse([rank([1, 2, 3]), rank([3, 2], 'dense', { weight: 2 })], { method: 'qdrant-rrf' });
  close(out.hits.find((h) => h.id === 3).score, 1 / 4 + 1 / 1.5);
  close(out.hits.find((h) => h.id === 2).score, 1 / 3 + 1 / 2);
  close(out.hits.find((h) => h.id === 1).score, 1 / 2);
});

test('distance direction and equal-score sources stay calibrated', () => {
  const left = scored([5, 2, 1]),
    right = scored([1, 1, 1], 'dense', { order: 'asc', weight: 2 });
  const out = fuse([left, right], { method: 'relative' });
  assert.deepEqual(
    out.hits.map((x) => x.score),
    [3, 2.25, 2],
  );
  assert.deepEqual(ids(fuse([{ ...left, order: 'asc' }], { method: 'relative' })), [2, 1, 0]);
  assert.deepEqual(
    fuse([right], { method: 'dbsf' }).hits.map((x) => x.score),
    [1, 1, 1],
  );
  const scores = fuse([scored([0, 1, 2])], { method: 'dbsf' }).hits;
  close(scores[0].score, 2 / 3);
  close(scores[2].score, 1 / 3);
  assert.deepEqual(fuse([scored([0])], { method: 'dbsf' }).hits, [{ id: 0, score: 0.5, matches: 1 }]);
});

test('normalization handles huge and subnormal coordinates', () => {
  for (const values of [
    [-Number.MAX_VALUE, 0, Number.MAX_VALUE],
    [Number.MIN_VALUE, 2 * Number.MIN_VALUE, 3 * Number.MIN_VALUE],
    [1, 1 + Number.EPSILON, 1 + 2 * Number.EPSILON],
  ]) {
    assert.deepEqual(
      fuse([scored(values)], { method: 'relative' }).hits.map((h) => h.score),
      [1, 0.5, 0],
    );
    const ds = fuse([scored(values)], { method: 'dbsf' }).hits;
    close(ds[0].score, 2 / 3);
    close(ds[2].score, 1 / 3);
  }
  assert.throws(
    () =>
      fuse([rank([1], 'a', { weight: Number.MAX_VALUE }), rank([1], 'b', { weight: Number.MAX_VALUE })], {
        k: 0,
      }),
    /numeric range/,
  );
});

test('safe aliases map to one document, textual keys and wide neighbors stay distinct', () => {
  const lo = 9007199254740992n,
    hi = lo + 1n;
  const out = fuse([rank([1, hi, lo, '1', '__proto__']), rank([1n, lo, hi], 'vectors')]);
  assert.equal(out.total, 5);
  assert.deepEqual(ids(out), [1, lo, hi, '1', '__proto__']);
  assert.equal(out.hits[0].matches, 2);
  assert.throws(() => fuse([rank([1n, 1])]), /Duplicate ID/);
  assert.throws(() => fuse([rank([Number(hi)])]), /bigint/);
  assert.deepEqual(ids(fuse([scored([3, 3, 3])], { method: 'relative' })), [0, 1, 2]);
});

test('visibility runs once per identity before rank and distribution estimates', () => {
  const calls = [];
  const list = [rank([1, 2, 3]), rank([1n, 3, 2], 'vectors')];
  const out = fuse(list, {
    filter: (id) => {
      calls.push(id);
      return id !== 1;
    },
    explain: true,
    k: 0,
  });
  assert.deepEqual(calls, [1, 2, 3]);
  assert.deepEqual(ids(out), [2, 3]);
  assert.equal(out.hits[0].score, 1.5);
  assert.deepEqual(ids(fuse([scored([10, 2, 1])], { filter: (id) => id !== 0, method: 'relative' })), [1, 2]);
  assert.equal(fuse([rank([1], 'off', { weight: 0 })]).total, 0);
});

test('snapshot mismatches and invalid ranking inputs fail before returning partial results', () => {
  const list = rank([1, 2, 3]);
  assert.throws(() => fuse([]), /at least one/);
  for (const value of [undefined, null, '', ' ', NaN, 9007199254740992]) {
    assert.throws(() => fuse([{ ...list, snapshot: value }]));
  }
  assert.throws(() => fuse([list, rank([3], 'v', { snapshot: 2n })]), /mismatch/);
  assert.throws(() => fuse([list], { snapshot: 'other' }), /mismatch/);
  assert.throws(() => fuse([list, list]), /Duplicate source/);
  assert.throws(() => fuse([scored([NaN])]), /finite/);
  assert.throws(() => fuse([scored([Infinity])]), /finite/);
  assert.throws(() => fuse([rank([1], 'a', { order: 'cost' })]), /direction/);
  assert.throws(() => fuse([rank([1], 'a', { weight: -1 })]), /weight/);
  for (const options of [
    { method: 'ff' },
    { method: 'dbsf', k: 3 },
    { limit: -1 },
    { limit: 1.1 },
    { offset: Number.MAX_SAFE_INTEGER, limit: 1 },
    { k: -1 },
    { method: 'qdrant-rrf', k: 0 },
    { minScore: NaN },
    { minSources: 0 },
  ]) {
    assert.throws(() => fuse([list], options));
  }
  assert.throws(() => fuse([rank([''])]), /nonempty/);
  assert.deepEqual(fuse([rank([])]), { snapshot: 'daily', hits: [], nextOffset: null, total: 0 });
});

test('pagination and bounded selection match a separate full sort for random rankings', () => {
  let seed = 1256983;
  const random = () => (seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0);
  for (let iteration = 0; iteration < 160; iteration++) {
    const scores = new Map();
    const lists = Array.from({ length: (random() % 5) + 1 }, (_, s) => {
      const sample = Array.from(
        new Set(Array.from({ length: random() % 130 }, () => BigInt(random() % 147) + 9007199254740991n)),
      );
      const weight = ((random() % 5) + 1) / 3;
      for (let i = 0; i < sample.length; i++) {
        scores.set(sample[i], (scores.get(sample[i]) ?? 0) + weight / (60 + i + 1));
      }
      return rank(sample, String(s), { weight });
    });
    const expected = Array.from(scores.keys()).sort(
      (a, b) => scores.get(b) - scores.get(a) || (a < b ? -1 : 1),
    );
    for (const [offset, limit] of [
      [0, 0],
      [0, 1],
      [3, 8],
      [11, 15],
      [6, 67],
      [55, 100],
      [500, 3],
    ]) {
      const out = fuse(lists, { offset, limit });
      assert.equal(out.total, expected.length);
      assert.deepEqual(ids(out), expected.slice(offset, offset + limit));
      assert.equal(out.nextOffset, limit && offset + limit < expected.length ? offset + limit : null);
      for (const item of out.hits) {
        close(item.score, scores.get(item.id));
      }
    }
  }
});

test('parallel retrievers validate the requested snapshot and preserve input order', async () => {
  const events = [];
  let release;
  const gate = new Promise((r) => {
    release = r;
  });
  const results = await search(
    [
      {
        name: 'a',
        async search({ snapshot, limit }) {
          events.push(['a', limit]);
          await gate;
          return { snapshot, hits: [{ id: 2n, score: 1 }] };
        },
      },
      {
        name: 'b',
        search({ snapshot, limit }) {
          events.push(['b', limit]);
          release();
          return { snapshot, hits: [{ id: 2n, score: 1 }] };
        },
      },
    ],
    { snapshot: 9007199254740997n, candidates: 20, explain: true },
  );
  assert.deepEqual(events, [
    ['a', 20],
    ['b', 20],
  ]);
  assert.deepEqual(
    results.hits[0].contributions.map((x) => x.source),
    ['a', 'b'],
  );
  await assert.rejects(
    search([{ name: 'v', search: () => rank([1, 2]) }], { snapshot: 'daily', limit: 1, candidates: 1 }),
    /candidate list/,
  );
  await assert.rejects(search([], { snapshot: 'daily', candidates: 2 }), /depth/);
});

test('a stale result cancels pending siblings and an external abort releases an unresponsive retriever', async () => {
  let signal;
  const pending = {
    name: 'slow',
    search: (request) => {
      signal = request.signal;
      return new Promise(() => {});
    },
  };
  await assert.rejects(
    search([pending, { name: 'stale', search: () => rank([1]) }], { snapshot: 'live' }),
    /mismatch/,
  );
  assert.equal(signal.aborted, true);
  const controller = new AbortController();
  const work = search([pending], { snapshot: 'live', signal: controller.signal });
  controller.abort(new Error('cancelled by caller'));
  await assert.rejects(work, /cancelled by caller/);
  await assert.rejects(
    search([pending], { snapshot: 'live', signal: controller.signal }),
    /cancelled by caller/,
  );
});

test('disabled retrievers stay idle and malformed visibility decisions stop the query', async () => {
  const off = {
    name: 'test',
    weight: 0,
    search() {
      throw new Error('unexpected call');
    },
  };
  const result = await search([off], { snapshot: 'daily' });
  assert.equal(result.total, 0);
  await assert.rejects(search([{ ...off, weight: -2 }], { snapshot: 'daily' }), /weight/);
  assert.throws(() => fuse([rank([1])], { filter: async () => false }), /boolean/);
});

test('all scoring methods return the same prefix for full and bounded selection', () => {
  const sources = Array.from({ length: 8 }, (_, i) => ({
    name: 'facet' + i,
    snapshot: 1234,
    hits: Array.from({ length: 503 }, (_, j) => ({
      id: j % 3 === 0 ? 'item' + ((j + i * 6) % 600) : BigInt((j + i * 6) % 600),
      score: 573 - j,
    })),
    weight: 1 + i / 3,
  }));
  for (const method of ['rrf', 'qdrant-rrf', 'dbsf', 'relative']) {
    const options = { method, filter: (x) => String(x).length < 7, minSources: 2, explain: true };
    const all = fuse(sources, { ...options, limit: 1000 });
    const page = fuse(sources, { ...options, limit: 17, offset: 22 });
    assert.deepEqual(page.hits, all.hits.slice(22, 39));
    assert.equal(page.total, all.total);
  }
});

test('disjoint candidate windows can page beyond the depth of either retriever', async () => {
  const left = rank([9007199254740992n, 9007199254740993n, 9007199254740994n]);
  const right = rank(['001', 'e\u0301', '東口'], 'labels');
  let calls = 0;
  const sources = [left, right].map((list) => ({
    name: list.name,
    search({ limit, snapshot }) {
      calls++;
      assert.equal(limit, 3);
      assert.equal(snapshot, list.snapshot);
      return list;
    },
  }));
  const options = { snapshot: 'daily', candidates: 3, explain: true };
  const all = fuse([left, right], { ...options, limit: 6 });
  const result = await prepareSearch(sources, options);
  assert.equal(result.total, 6);
  assert.equal(result.snapshot, 'daily');
  const combined = [];
  for (let offset = 0; offset !== null;) {
    const page = result.page({ offset, limit: 2 });
    combined.push(...page.hits);
    offset = page.nextOffset;
  }
  assert.equal(calls, 2);
  assert.deepEqual(combined, all.hits);
  for (let offset = 0; offset !== null;) {
    const page = await search(sources, { ...options, offset, limit: 2 });
    assert.deepEqual(page, result.page({ offset, limit: 2 }));
    offset = page.nextOffset;
  }
  assert.equal(calls, 8);
});

test('prepared pages retain exact identities, visibility and explanations across input changes', () => {
  for (const method of ['rrf', 'qdrant-rrf', 'relative', 'dbsf']) {
    const lo = 9007199254740992n;
    const lists = [
      rank([1, '1', lo, lo + 1n, 'é', 'e\u0301']),
      rank([lo + 1n, 1n, 'e\u0301', 'é', lo], 'metadata', { weight: 2, order: 'asc' }),
    ];
    const options = { method, explain: true, minSources: 2, filter: (id) => id !== 'é' };
    const expected = fuse(lists, { ...options, limit: 20 });
    let visible = true;
    const calls = [];
    const results = prepareFusion(lists, {
      ...options,
      filter(id) {
        calls.push(id);
        return visible && options.filter(id);
      },
    });
    visible = false;
    lists[0].hits[0].score = -20;
    lists[1].hits.length = 0;
    const first = results.page({ limit: 1 });
    assert.throws(() => {
      first.hits[0].id = 99;
    }, TypeError);
    assert.throws(() => {
      first.hits[0].contributions[0].rank = 100;
    }, TypeError);
    assert.throws(() => {
      first.hits[0].contributions.pop();
    }, TypeError);
    first.hits.pop();
    assert.deepEqual(results.page(), expected);
    assert.deepEqual(results.page({ limit: 0 }), { ...expected, hits: [] });
    assert.deepEqual(results.page({ offset: 999 }), { ...expected, hits: [] });
    assert.deepEqual(calls, [1, '1', lo, lo + 1n, 'é', 'e\u0301']);
    assert.throws(() => results.page({ offset: Number.MAX_SAFE_INTEGER, limit: 1 }), /offset/);
    assert.throws(() => results.page({ limit: -1 }), /limit/);
  }
});

test('prepared retrieval propagates failures and skips disabled sources', async () => {
  const off = {
    name: 'off',
    weight: 0,
    search() {
      assert.fail();
    },
  };
  const options = { snapshot: 'daily' };
  assert.equal((await prepareSearch([off], options)).total, 0);
  const wrong = { name: 'wrong', search: () => rank([1], 'wrong', { snapshot: 'stale' }) };
  await assert.rejects(prepareSearch([wrong], options), /mismatch/);
  await assert.rejects(prepareSearch([off], { ...options, candidates: 0 }), /candidates/);
  await assert.rejects(prepareSearch([off], { ...options, signal: AbortSignal.abort() }), {
    name: 'AbortError',
  });
  const duplicate = { name: 'duplicate', search: () => rank([42, 42n]) };
  await assert.rejects(prepareSearch([duplicate], options), /Duplicate ID/);
});
