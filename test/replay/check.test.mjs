import assert from 'node:assert/strict';
import test from 'node:test';
import { checkLatest, createPlan, checkHistory, runReplay } from 'lakeflow/replay';

const model = {
  key: (row) => [row.tenant, row.id],
  revision: (row) => row.revision,
  deleted: (row) => row.deleted,
};
const make = (id, revision = 1, value = 'a', tenant = 'east') => ({ tenant, id, revision, value });

test('scalar keys cannot alias signed zero, typed integers or tagged composite values', () => {
  const byId = { key: (row) => row.id, revision: model.revision };
  const keys = [
    0,
    -0,
    0n,
    '0',
    '["negative-zero"]',
    1,
    1n,
    '1',
    9007199254740993n,
    null,
    'null',
    true,
    'true',
    [1],
    '["array",[1]]',
  ];
  const rows = keys.map((id) => make(id));
  const result = checkLatest(rows, structuredClone(rows).reverse(), byId);
  assert.equal(result.ok, true);
  assert.equal(result.expectedRows, keys.length);
  assert.throws(() => checkLatest([make(2 ** 53)], [], byId), RangeError);
  assert.throws(() => checkLatest([], [make(NaN)], byId), TypeError);
});

test('recover composite keys, genuine duplicates, nested data and latest tombstones', () => {
  const present = [
    make(9007199254740992n, 3n),
    make(9007199254740993n, 9007199254740993n),
    make('b|c', 1, [Uint8Array.of(1, 2), { hi: 'x' }], 'a'),
    make('c', 1, null, 'a|b'),
    make(1n),
    make('1'),
    make(1),
    make(2n, 0, 'a', 'west'),
  ];
  const rows = [
    ...present,
    ...present,
    make(9007199254740992n, 2n),
    make(9007199254740993n, 9007199254740992n),
    { ...make(2n, 1), deleted: true },
    make(2n, 0),
  ];
  const c = checkLatest(rows, structuredClone(present).reverse(), model);
  assert.deepEqual(c, {
    ok: true,
    expectedRows: present.length,
    actualRows: present.length,
    issues: [],
    issueCount: 0,
  });
});

test('all divergent rows count, and the sample is bounded independently of the verdict', () => {
  const events = [make(1), make(2), make(3), make(4), make(5), make(1, 0, 'a'), make(1, 0, 'b')];
  const actual = [make(1), make(1), make(2, 2), make(3, 0), make(4, 1, 'b'), make(6)];
  const r = checkLatest(events, actual, model);
  assert.deepEqual(
    r.issues.map((issue) => issue.kind),
    ['conflicting-revision', 'duplicate', 'ahead', 'stale', 'changed', 'unexpected', 'missing'],
  );
  for (const limit of [0, 1, 3]) {
    const result = checkLatest(events, actual, { ...model, maxIssues: limit });
    assert.equal(result.ok, false);
    assert.equal(result.issueCount, 7);
    assert.equal(result.issues.length, limit);
  }
});

test('project extra sink fields and require distinct deletion state', () => {
  const projected = { ...model, project: (row) => row.value };
  assert(checkLatest([make(1)], [{ ...make(1), arrival: 1 }], projected).ok);
  assert(!checkLatest([make(1)], [{ ...make(1), deleted: true }], projected).ok);
  assert(!checkLatest([make(1), { ...make(1), deleted: true }], [make(1)], projected).ok);
  assert.throws(() => checkLatest([make(1, 1.1)], [], model), /revision/);
  assert.throws(() => checkLatest([make(1, Number.MAX_SAFE_INTEGER + 1)], [], model), /revision/);
  assert.throws(() => checkLatest([], [], { ...model, maxIssues: -1 }), /maxIssues/);
});

test('the checker catches an arrival-order sink and 32 shuffled histories converge with versioned upserts', async () => {
  const events = Array.from({ length: 40 }, (_, i) => make(BigInt(i) + 9007199254740992n, 9, i));
  const input = events.flatMap((row) => [row, { ...row, revision: 2 }, { ...row, revision: 6 }, row]);
  let failures = 0;
  for (let seed = 0; seed < 32; seed++) {
    const plan = createPlan(input, {
      seed,
      shuffleWindow: 19,
      duplicateRate: 0.4,
      restartRate: 0.2,
      lostAckRate: 0.3,
    });
    const durable = new Map();
    let live = new Map();
    const wrong = new Map();
    const report = await runReplay(
      plan,
      {
        apply(row) {
          wrong.set(row.id, row);
          if ((live.get(row.id)?.revision ?? -1) < row.revision) {
            live.set(row.id, row);
            durable.set(row.id, row);
          }
        },
        restart() {
          live = new Map(durable);
        },
        read() {
          return live.values();
        },
      },
      model,
    );
    assert(report.ok);
    assert(checkHistory(plan, report.history).ok);
    if (!checkLatest(input, wrong.values(), model).ok) {
      failures++;
    }
    assert.deepEqual(
      report.rows.toSorted((a, b) => Number(a.id - b.id)),
      events,
    );
  }
  assert.equal(failures, 32);
});

test('a reused source row preserves conflicts and late tombstones across cursor advances', () => {
  function* corrections() {
    const row = make(9007199254740993n, 2, Uint8Array.of(7));
    yield row;
    row.value[0] = 8;
    yield row;
    row.revision = 3;
    row.value[0] = 9;
    yield row;
    row.revision = 1;
    row.deleted = true;
    yield row;
  }
  const latest = make(9007199254740993n, 3, Uint8Array.of(9));
  const result = checkLatest(corrections(), [], model);
  assert.equal(result.ok, false);
  assert.equal(result.expectedRows, 1);
  assert.deepEqual(
    result.issues.map((issue) => issue.kind),
    ['conflicting-revision', 'missing'],
  );
  assert.deepEqual(result.issues[0].expected.value, Uint8Array.of(7));
  assert.deepEqual(result.issues[0].actual.value, Uint8Array.of(8));
  assert.deepEqual(result.issues[1].expected, latest);
  assert.equal(checkLatest(corrections(), [latest], { ...model, maxIssues: 0 }).issueCount, 1);
});

test('a reused snapshot row keeps each sampled revision and nested value', () => {
  function* cursor() {
    const row = make(1, 2, [null]);
    yield row;
    row.revision = 3;
    row.value[0] = 'repeated';
    yield row;
    row.id = 2;
    row.value[0] = 'other';
    yield row;
  }
  const result = checkLatest([make(1, 3, [null])], cursor(), model);
  assert.equal(result.issueCount, 3);
  assert.deepEqual(
    result.issues.map((i) => [i.kind, i.actual.id, i.actual.revision, i.actual.value]),
    [
      ['stale', 1, 2, [null]],
      ['duplicate', 1, 3, ['repeated']],
      ['unexpected', 2, 3, ['other']],
    ],
  );
});

test('a shared cursor preserves conflicting revisions and samples before its next read', () => {
  const page = new Uint8Array(new SharedArrayBuffer(1024));
  const value = page.subarray(17, 19);
  function* source() {
    value.fill(1);
    yield make(1, 2, [{ value }]);
    value.fill(2);
    yield make(1, 2, [{ value }]);
  }
  const report = checkLatest(source(), [make(1, 2, [{ value: Uint8Array.of(2, 2) }])], model);
  assert.equal(report.ok, false);
  assert.deepEqual(
    report.issues.map((issue) => issue.kind),
    ['conflicting-revision', 'changed'],
  );
  page.fill(9);
  const first = report.issues[0];
  assert.deepEqual(first.expected.value[0].value, Uint8Array.of(1, 1));
  assert.deepEqual(first.actual.value[0].value, Uint8Array.of(2, 2));
  assert.equal(first.actual.value[0].value.buffer.byteLength, 2);
});

test('source and snapshot may share one driver page while sampled binary keys stay independent', () => {
  const bytes = new Uint8Array(new SharedArrayBuffer(8192)).subarray(11, 12);
  const row = make(bytes, 1, 'first');
  bytes[0] = 1;
  function* cursor() {
    bytes[0] = 2;
    yield row;
  }
  const report = checkLatest([row], cursor(), model);
  const sample = checkLatest([], [row], model).issues[0];
  bytes[0] = 3;
  assert.deepEqual(
    report.issues.map((issue) => [issue.kind, issue.key[1][0]]),
    [
      ['unexpected', 2],
      ['missing', 1],
    ],
  );
  assert.equal(sample.key[1], sample.actual.id);
  assert.deepEqual(sample.actual.id, Uint8Array.of(2));
  assert.equal(sample.actual.id.buffer.byteLength, 1);
});
