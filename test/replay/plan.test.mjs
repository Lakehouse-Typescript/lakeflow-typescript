import test from 'node:test';
import assert from 'node:assert/strict';
import {
  createPlan,
  parsePlan,
  serializePlan,
  runReplay,
  checkHistory,
  ReplayError,
  replayOffsets,
} from 'lakeflow/replay';

const fault = { lostAckRate: 1, duplicateRate: 1, restartRate: 1 };
const clean = { lostAckRate: 0, duplicateRate: 0, restartRate: 0 };
const model = { key: (row) => row.id, revision: (row) => row.revision };
const data = [
  { id: 9007199254740992n, revision: 2, nested: [new Date(1), Uint8Array.of(1, 2)] },
  { id: 9007199254740993n, revision: 3, nested: [null, true, '1', 'x\0y'] },
];

test('portable schedules reproduce exact 64-bit IDs, byte slices, dates and user fields that resemble tags', () => {
  const row = {
    ...data[0],
    payload: Uint8Array.of(1, 2, 3).subarray(1),
    '': -0,
    nested: [['bigint', '1'], ['object', []], { ['__proto__']: 'text' }, '👩‍🔬'],
  };
  const original = createPlan([row, ...data], { seed: 0xffffffff, shuffleWindow: 2 });
  const serialized = serializePlan(original);
  assert.deepEqual(parsePlan(serialized), original);
  assert.deepEqual(parsePlan(serialized).events[0], row);
  row.payload.fill(9);
  assert.notDeepEqual(original.events[0], row);
  assert.equal(serializePlan(parsePlan(serialized)), serialized);
  assert.throws(() => {
    original.steps[0].index = 1;
  }, TypeError);
});

test('the seed controls shuffling and retries remain attached to their source index', () => {
  const rows = Array.from({ length: 25 }, (_, i) => i);
  const options = { ...fault, seed: 111, shuffleWindow: 7 };
  const a = createPlan(rows, options);
  assert.deepEqual(a.steps, createPlan(rows, options).steps);
  assert.notDeepEqual(a.steps, createPlan(rows, { ...options, seed: 110 }).steps);
  assert.equal(a.steps.length, rows.length * 4);
  const initial = [];
  for (let i = 0; i < rows.length; i++) {
    const [first, restart, retry, duplicate] = a.steps.slice(i * 4, i * 4 + 4);
    initial.push(first.index);
    assert.equal(Math.floor(first.index / 7), Math.floor(i / 7));
    assert.deepEqual([restart.index, retry.index, duplicate.index], [first.index, first.index, first.index]);
    assert.deepEqual(
      [first.kind, restart.type, retry.kind, duplicate.kind],
      ['initial', 'restart', 'retry', 'duplicate'],
    );
    assert.deepEqual([first.attempt, retry.attempt, duplicate.attempt], [1, 2, 3]);
    assert.deepEqual([first.loseAck, retry.loseAck, duplicate.loseAck], [true, false, false]);
  }
  assert.deepEqual(
    initial.toSorted((x, y) => x - y),
    rows,
  );
});

test('malformed plans and lossy values fail before replay', () => {
  for (const bad of [
    { seed: -1 },
    { seed: 2 ** 32 },
    { seed: 3.2 },
    { duplicateRate: 1.01 },
    { lostAckRate: -1 },
    { restartRate: NaN },
    { shuffleWindow: 0 },
    { shuffleWindow: 1.5 },
  ]) {
    assert.throws(() => createPlan([], bad), RangeError);
  }
  const circular = {};
  circular.self = circular;
  for (const bad of [
    circular,
    9007199254740992,
    new Map(),
    [undefined],
    new Date(NaN),
    NaN,
    Infinity,
    Symbol('x'),
  ]) {
    assert.throws(() => createPlan([bad]));
  }
  assert.throws(() => createPlan({}), /array/);
  for (const text of [
    'null',
    '[]',
    '{"format":"lakehouse-replay/1","events":[],"options":{}}',
    '{"format":"v2"}',
  ]) {
    assert.throws(() => parsePlan(text));
  }
  const original = JSON.parse(serializePlan(createPlan([])));
  for (const value of [
    ['bytes', 'wrong!'],
    ['bigint', '1.3'],
    ['bigint', '-0'],
    ['other', 1],
    {},
    ['date', '2020'],
    [
      'object',
      [
        ['x', 1],
        ['x', 2],
      ],
    ],
    [],
    ['array', 3],
    9007199254740992,
  ]) {
    assert.throws(() => parsePlan(JSON.stringify({ ...original, events: [value] })));
  }
});

test('the runner isolates adapter mutation and records an exact invocation/outcome sequence', async () => {
  const plan = createPlan(data, fault);
  const persisted = new Map();
  const journal = [];
  let opened = 1;
  const result = await runReplay(
    plan,
    {
      apply(row, step) {
        assert.deepEqual(row, data[step.index]);
        persisted.set(row.id, structuredClone(row));
        row.nested.pop();
        row.revision = 99;
      },
      restart() {
        opened++;
      },
      async *read() {
        yield* persisted.values();
      },
    },
    model,
    {
      onHistory: (entry) => {
        journal.push(structuredClone(entry));
      },
    },
  );
  assert.equal(result.ok, true);
  assert.equal(result.actualRows, 2);
  assert.equal(result.writes, 6);
  assert.equal(result.retries, 2);
  assert.equal(result.lostAcks, 2);
  assert.equal(result.duplicates, 2);
  assert.equal(result.restarts, 2);
  assert.equal(opened, 3);
  assert.deepEqual(journal, result.history);
  assert.deepEqual(plan.events, data);
  assert.deepEqual(checkHistory(plan, journal), { ok: true, checked: 16 });
  for (const history of [
    journal.slice(0, -1),
    [...journal, journal[0]],
    journal.toReversed(),
    journal.with(2, { ...journal[2], phase: 'ack' }),
    journal.with(4, { ...journal[4], step: { ...journal[4].step, index: 1 } }),
  ]) {
    assert.equal(checkHistory(plan, history).ok, false);
  }
});

test('an omitted restart hook is rejected before any writes', async () => {
  let writes = 0;
  await assert.rejects(
    runReplay(
      createPlan(data, fault),
      {
        apply() {
          writes++;
        },
        read() {
          return [];
        },
      },
      model,
    ),
    /adapter.restart/,
  );
  assert.equal(writes, 0);
});

test('failures carry the operation history and original error', async () => {
  const error = new Error('disk offline');
  const plan = createPlan(data, fault);
  for (const step of ['apply', 'restart', 'read']) {
    const adapter = {
      apply() {},
      restart() {},
      read() {
        return [];
      },
      [step]() {
        throw error;
      },
    };
    await assert.rejects(runReplay(plan, adapter, model), (failure) => {
      assert(failure instanceof ReplayError);
      assert.equal(failure.cause, error);
      assert.equal(failure.history.at(-1).phase, step === 'read' ? 'ack' : 'error');
      if (step !== 'read') {
        assert.equal(checkHistory(plan, failure.history).ok, false);
      }
      return true;
    });
  }
});

test('an abort stops the next operation and the history callback can persist the last completion', async () => {
  const ctl = new AbortController();
  const journal = [];
  await assert.rejects(
    runReplay(
      createPlan(data, clean),
      {
        apply() {
          ctl.abort();
        },
        read() {
          assert.fail();
        },
      },
      model,
      {
        signal: ctl.signal,
        onHistory: (entry) => {
          journal.push(entry);
        },
      },
    ),
    { name: 'AbortError' },
  );
  assert.deepEqual(
    journal.map((e) => e.phase),
    ['invoke', 'ack'],
  );
});

test('an empty replay still checks the destination for leftover data', async () => {
  const plan = createPlan([]);
  const result = await runReplay(
    plan,
    {
      apply() {
        assert.fail();
      },
      read() {
        return data;
      },
    },
    model,
  );
  assert.equal(result.ok, false);
  assert.equal(result.issueCount, 2);
  assert.deepEqual(result.history, []);
});

test('partition offsets survive shuffled retries, duplicates, restarts and a fresh plan parse', () => {
  const start = new Map([
    [0, 9007199254740993n],
    [2, 9223372036854775800n],
  ]);
  const rows = Array.from({ length: 45 }, (_, index) => ({
    id: index % 5,
    revision: index % 3,
    partition: index % 3,
  }));
  const plan = createPlan(rows, { ...fault, seed: 59, shuffleWindow: 19 });
  const choose = (row) => row.partition;
  let calls = 0;
  const ranges = replayOffsets(plan, {
    partition(row) {
      calls++;
      return choose(row);
    },
    start,
  });
  assert.equal(calls, rows.length);
  assert.equal(ranges.length, rows.length);
  assert.deepEqual(replayOffsets(parsePlan(serializePlan(plan)), { partition: choose, start }), ranges);
  const next = new Map(start);
  const assigned = new Map();
  for (const step of plan.steps) {
    const { index } = step;
    if (step.kind === 'initial') {
      const partition = rows[index].partition;
      const from = next.get(partition) ?? 0n;
      assigned.set(index, { partition, from, to: from + 1n });
      next.set(partition, from + 1n);
    }
    assert.deepEqual(ranges[index], assigned.get(index));
  }
  assert.equal(start.get(0), 9007199254740993n);
  assert.equal(next.get(0), 9007199254741008n);
  assert.equal(next.get(1), 15n);
  assert.equal(next.get(2), 9223372036854775815n);
  assert.throws(() => {
    ranges[0].from = 0n;
  }, TypeError);
  assert.throws(() => {
    ranges.pop();
  }, TypeError);
  assert.deepEqual(replayOffsets(createPlan([])), []);
  assert.deepEqual(replayOffsets(createPlan(data, fault)), [
    { partition: 0, from: 0n, to: 1n },
    { partition: 0, from: 1n, to: 2n },
  ]);
});

test('offset assignment validates bootstrap positions and source indices', () => {
  const plan = createPlan(data, clean);
  for (const partition of [-1, 1.5, 2 ** 53, null, undefined]) {
    assert.throws(() => replayOffsets(plan, { partition: () => partition }), /partition/);
    assert.throws(() => replayOffsets(plan, { start: new Map([[partition, 0n]]) }), /partition/);
  }
  for (const offset of [-1n, 0, '1', undefined]) {
    assert.throws(() => replayOffsets(plan, { start: new Map([[1, offset]]) }), /offset/);
  }
  for (const steps of [[], [plan.steps[0], plan.steps[0]], [{ ...plan.steps[0], index: 3 }]]) {
    assert.throws(() => replayOffsets({ ...plan, steps }), /initial write/);
  }
});

test('replay captures shared bytes before the adapter advances and detects an incorrect first row', async () => {
  const page = new Uint8Array(new SharedArrayBuffer(32768));
  const view = page.subarray(8, 10);
  const row = (id) => ({ id, revision: 1, payload: [{ view }] });
  view.fill(2);
  const plan = createPlan([row(1), row(2)], { ...clean, lostAckRate: 1 });
  view.fill(8);
  const report = await runReplay(
    plan,
    {
      apply(event) {
        const bytes = event.payload[0].view;
        assert.deepEqual(bytes, Uint8Array.of(2, 2));
        assert.equal(bytes.buffer.byteLength, 2);
        bytes.fill(9);
      },
      async *read() {
        view.fill(1);
        yield row(1);
        view.fill(2);
        yield row(2);
      },
    },
    model,
  );
  assert.equal(report.ok, false);
  assert.deepEqual(
    report.issues.map((i) => [i.kind, i.key]),
    [['changed', 1]],
  );
  page.fill(9);
  assert.deepEqual(
    report.rows.map((r) => [...r.payload[0].view]),
    [
      [1, 1],
      [2, 2],
    ],
  );
  assert.equal(report.issues[0].actual.payload[0].view[0], 1);
  assert.equal(report.issues[0].expected.payload[0].view[0], 2);
});

test('tiny binary cells keep just their visible bytes and preserve ordinary replay fields', async () => {
  const page = Buffer.alloc(1024 * 1024, 7);
  const view = page.subarray(9345, 9348);
  const record = { id: 1n, revision: 3n, ['__proto__']: [view, -0, new Date(1), null], other: view };
  const plan = createPlan([record], clean);
  const report = await runReplay(plan, { apply() {}, read: () => [record] }, model);
  assert(report.ok);
  page.fill(0);
  const captured = report.rows[0];
  assert.equal(Object.getPrototypeOf(captured), Object.prototype);
  assert.equal(captured.other, captured.__proto__[0]);
  assert.equal(captured.other.byteOffset, 0);
  assert.equal(captured.other.buffer.byteLength, 3);
  assert.deepEqual(captured.__proto__, [Uint8Array.of(7, 7, 7), -0, new Date(1), null]);
});
