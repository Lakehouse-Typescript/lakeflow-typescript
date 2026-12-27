import assert from 'node:assert/strict';
import { test } from 'node:test';
import { join } from 'node:path';
import { Pipeline, expect, fromRows } from 'lakeflow-typescript';
import { temporary } from './temp.mjs';

test('streaming transforms see only new rows and views read full, isolated tables', async () => {
  const input = [{ value: 1 }, { value: -2 }, { value: 0 }];
  const p = new Pipeline('quality');
  const source = p.connect('raw', fromRows(input));
  const batches = [];
  const valid = p.streamingTable(
    'valid',
    source,
    (rows) => {
      batches.push(rows.length);
      return rows;
    },
    {
      expectations: [
        expect('large', (r) => r.value >= 2),
        expect('positive', (r) => r.value > 0, 'drop'),
        expect('nonzero', (r) => r.value !== 0, 'drop'),
      ],
    },
  );
  const view = p.temporaryView('twice', [valid], (rows) =>
    rows.map((r) => {
      r.value *= 2;
      return r;
    }),
  );
  const total = p.materializedView('total', [valid, view], (a, b) => [
    { n: a.length, sum: b.reduce((s, r) => s + r.value, 0) },
  ]);
  const { metrics } = await p.run();
  assert.equal(metrics[1].dropped, 2);
  assert.deepEqual(
    metrics[1].expectations.map((x) => x.failed),
    [3, 2, 1],
  );
  assert.throws(() => p.read(view), /No committed/);
  input.push({ value: 3 });
  await p.run();
  await p.run();
  assert.deepEqual(batches, [3, 1]);
  assert.deepEqual(p.read(total), [{ n: 2, sum: 8 }]);
  p.read(valid)[0].value = 400;
  assert.deepEqual(p.read(valid), [{ value: 1 }, { value: 3 }]);
  assert.deepEqual(p.read(source), input);
});

test('a failed update or full refresh rolls back every cursor, flow and table', async (t) => {
  const checkpoint = join(temporary(t), 'db');
  const rows = [{ n: 1 }];
  let enabled = true;
  function open() {
    const p = new Pipeline('safe', { checkpoint });
    const raw = p.connect('source', fromRows(rows));
    const sink = p.streamingTable('sink', raw, (rs) => rs, {
      expectations: [expect('enabled', () => enabled, 'fail')],
    });
    p.materializedView('stats', [sink], (rs) => [{ count: rs.length }]);
    return p;
  }
  await open().run();
  rows.push({ n: 2 });
  enabled = false;
  await assert.rejects(open().run(), /enabled/);
  await assert.rejects(open().run({ fullRefresh: true }), /enabled/);
  assert.deepEqual(open().read('source'), [{ n: 1 }]);
  assert.deepEqual(open().read('stats'), [{ count: 1 }]);
  assert.equal(open().history()[0].metrics[1].expectations[0].failed, 2);
  enabled = true;
  const p = open();
  assert.equal((await p.run()).version, 2);
  assert.deepEqual(p.read('sink'), rows);
  assert.deepEqual(
    p.history().map((e) => e.status),
    ['completed', 'failed', 'failed', 'completed'],
  );
  rows[0].n = 10;
  await assert.rejects(p.run(), /Append-only/);
  await p.run({ fullRefresh: true });
  assert.deepEqual(p.read('sink'), rows);
});

test('new flows backfill retained inputs and once flows replay on full refresh', async (t) => {
  const checkpoint = join(temporary(t), 'db');
  const live = [{ id: 1 }],
    archive = [{ id: 0 }];
  function open(backfill, revision) {
    const p = new Pipeline('flows', { checkpoint, revision });
    const target = p.createStreamingTable('all');
    const a = p.connect('a', fromRows(live));
    const b = p.connect('b', fromRows(archive));
    p.appendFlow('live', target, a, (rs) => rs);
    if (backfill) p.appendFlow('historical', target, b, (rs) => rs, { once: true });
    return p;
  }
  await open(false).run();
  const p = open(true);
  assert.deepEqual(
    p.plan().map((x) => x.name),
    ['a', 'b', 'all'],
  );
  await p.run();
  live.push({ id: 2 });
  archive.push({ id: -1 });
  await open(true).run();
  assert.deepEqual(
    p.read('all').map((x) => x.id),
    [1, 0, 2],
  );
  await assert.rejects(open(false).run(), /Definition changed/);
  await assert.rejects(open(true, '2').run(), /Definition changed/);
  await p.run({ fullRefresh: true });
  assert.deepEqual(
    p.read('all').map((x) => x.id),
    [1, 2, 0, -1],
  );
});

test('rejects invalid graphs and cross-pipeline handles before processing', async () => {
  const p = new Pipeline('graph');
  const a = p.createStreamingTable('a');
  const b = p.createStreamingTable('b');
  assert.throws(() => p.plan(), /Missing flow/);
  p.appendFlow('a_b', b, a, (rs) => rs);
  p.appendFlow('b_a', a, b, (rs) => rs);
  assert.throws(() => p.createStreamingTable('a'), /Duplicate/);
  assert.throws(() => new Pipeline('other').read(a), /Unknown/);
  assert.throws(() => p.appendFlow('a_b', a, b, (rs) => rs), /Duplicate/);
  await assert.rejects(p.run(), /cycle/);
});

test('concurrent instances cannot overwrite a newer checkpoint', async (t) => {
  const checkpoint = join(temporary(t), 'db');
  const gate = Promise.withResolvers();
  function open(n, wait) {
    const p = new Pipeline('race', { checkpoint });
    p.connect('src', {
      id: 'test',
      async read() {
        if (wait) await gate.promise;
        return { rows: [{ n }], cursor: n };
      },
    });
    return p;
  }
  const slow = open(1, true);
  const run = slow.run();
  await assert.rejects(slow.run(), /already running/);
  await open(2, false).run();
  gate.resolve();
  await assert.rejects(run, /Checkpoint changed/);
  assert.deepEqual(slow.read('src'), [{ n: 2 }]);
  assert.equal(slow.history()[0].version, 0);
});

test('custom connectors retain opaque cursors and pipeline namespaces in one file', async (t) => {
  const checkpoint = join(temporary(t), 'db');
  for (const name of ['alpha', 'beta', 'alpha']) {
    const p = new Pipeline(name, { checkpoint });
    p.connect('src', {
      id: 'offset',
      read({ next = 0n } = {}) {
        return { rows: [{ next }], cursor: { next: next + 1n } };
      },
    });
    await p.run();
  }
  assert.deepEqual(new Pipeline('alpha', { checkpoint }).read('src'), [{ next: 0n }, { next: 1n }]);
  assert.deepEqual(new Pipeline('beta', { checkpoint }).read('src'), [{ next: 0n }]);
});

test('an append during a read remains visible in the next update', async () => {
  const input = [{ id: 1 }];
  const p = new Pipeline('concurrent');
  p.connect('input', fromRows(input));
  const first = p.run();
  input.push({ id: 2 });
  await first;
  assert.deepEqual(p.read('input'), [{ id: 1 }]);
  await p.run();
  assert.deepEqual(p.read('input'), input);
});

for (const mode of ['memory', 'sqlite']) {
  test(`independent ${mode} deliveries resume, survive a failed refresh and reset on full refresh`, async (t) => {
    const checkpoint = mode === 'sqlite' ? join(temporary(t), 'state.sqlite') : undefined;
    const input = [{ id: 1 }];
    const p = new Pipeline('deliver', { checkpoint });
    let valid = true;
    const stream = p.connect('orders', fromRows(input), {
      expectations: [expect('valid', () => valid, 'fail')],
    });
    const batches = [];
    const save = (rows) => batches.push(rows.map((row) => row.id));
    await p.run();
    assert.equal(await p.deliver('a', stream, save), 1);
    input.push({ id: 2 });
    await p.run();
    await assert.rejects(
      p.deliver('a', stream, () => {
        throw new Error('unavailable');
      }),
      /unavailable/,
    );
    assert.equal(await p.deliver('b', stream, save), 2);
    assert.equal(await p.deliver('a', stream, save), 1);
    valid = false;
    await assert.rejects(p.run({ fullRefresh: true }), /valid/);
    assert.equal(await p.deliver('b', stream, save), 0);
    valid = true;
    await p.run({ fullRefresh: true });
    assert.equal(await p.deliver('a', stream, save), 2);
    assert.deepEqual(batches, [[1], [1, 2], [2], [1, 2]]);
  });
}

test('late acknowledgement leaves a concurrently refreshed stream ready for delivery', async (t) => {
  const checkpoint = join(temporary(t), 'state.sqlite');
  function open(rows) {
    const p = new Pipeline('deliver', { checkpoint });
    const source = p.connect('source', fromRows(rows));
    return { p, source };
  }
  const first = open([{ id: 1 }]);
  await first.p.run();
  const refreshed = open([{ id: 2 }]);
  await assert.rejects(
    first.p.deliver('sink', first.source, () => refreshed.p.run({ fullRefresh: true })),
    /changed during delivery/,
  );
  assert.equal(
    await refreshed.p.deliver('sink', refreshed.source, (rows) => assert.deepEqual(rows, [{ id: 2 }])),
    1,
  );
});
