import { test } from 'node:test';
import assert from 'node:assert/strict';
import { join } from 'node:path';
import { writeFileSync, renameSync } from 'node:fs';
import { DatabaseSync } from 'node:sqlite';
import { deserialize, serialize } from 'node:v8';
import { Pipeline, jsonFiles, expect } from 'lakeflow-typescript';
import { temporary } from './temp.mjs';

function counter(count) {
  return {
    id: 'counter',
    read(cursor = 0) {
      return { rows: Array.from({ length: count }, (_, i) => ({ id: cursor + i })), cursor: cursor + count };
    },
  };
}

function database(path, action) {
  const db = new DatabaseSync(path);
  try {
    return action(db);
  } finally {
    db.close();
  }
}

test('append commits preserve earlier pages and scans read only the requested range', async (t) => {
  const checkpoint = join(temporary(t), 'db');
  function open(count) {
    const p = new Pipeline('pages', { checkpoint });
    const src = p.connect('input', counter(count));
    p.streamingTable('out', src, (rs) => rs);
    return p;
  }
  await open(2051).run();
  const ends = () =>
    database(checkpoint, (db) =>
      db
        .prepare("SELECT end_row FROM row_pages WHERE dataset='out' ORDER BY end_row")
        .all()
        .map((row) => row.end_row),
    );
  assert.deepEqual(ends(), [1024, 2048, 2051]);
  database(checkpoint, (db) =>
    db.exec(`
    CREATE TRIGGER keep_pages BEFORE DELETE ON row_pages BEGIN SELECT RAISE(ABORT,'unexpected delete'); END;
    CREATE TRIGGER keep_data BEFORE UPDATE ON row_pages BEGIN SELECT RAISE(ABORT,'unexpected rewrite'); END;
  `),
  );
  const p = open(13);
  await p.run();
  assert.deepEqual(ends(), [1024, 2048, 2051, 2064]);
  const batches = [...p.scan('out', { offset: 2046, limit: 11, batchSize: 4 })];
  assert.deepEqual(
    batches.map((b) => b.length),
    [4, 4, 3],
  );
  assert.deepEqual(
    batches.flat().map((r) => r.id),
    Array.from({ length: 11 }, (_, i) => 2046 + i),
  );
  assert.deepEqual([...p.scan('out', { offset: 2064 })], []);
  assert.throws(() => [...p.scan('out', { limit: -1 })], /nonnegative/);
  assert.throws(() => [...p.scan('out', { batchSize: 0 })], /positive/);
  // A range read past an unreadable historical page must still work.
  database(checkpoint, (db) =>
    db.exec("DROP TRIGGER keep_pages; DELETE FROM row_pages WHERE dataset='out' AND end_row=1024"),
  );
  assert.deepEqual([...p.scan('out', { offset: 2063 })], [[{ id: 2063 }]]);
  assert.throws(() => p.read('out'), /page boundary|Missing checkpoint/);
});

test('a scan detects a concurrent commit between batches', async (t) => {
  const checkpoint = join(temporary(t), 'db');
  const p = new Pipeline('scan', { checkpoint });
  const source = p.connect('source', counter(10));
  await p.run();
  const iter = p.scan(source, { batchSize: 3 });
  const first = iter.next().value;
  first[0].id = 888;
  assert.equal(p.read(source)[0].id, 0);
  await p.run({ fullRefresh: true });
  assert.throws(() => iter.next(), /Checkpoint changed/);
});

test('failed page insert rolls back rows, cursors, refresh and delivery progress', async (t) => {
  const checkpoint = join(temporary(t), 'db');
  const p = new Pipeline('rollback', { checkpoint });
  const source = p.connect('source', counter(2));
  p.streamingTable('out', source, (rows) => rows);
  await p.run();
  await p.deliver('sink', source, () => {});
  database(checkpoint, (db) =>
    db.exec(`CREATE TRIGGER stop_insert BEFORE INSERT ON row_pages WHEN new.dataset = 'out'
    BEGIN SELECT RAISE(ABORT,'simulated disk failure'); END;`),
  );
  for (const fullRefresh of [false, true])
    await assert.rejects(p.run({ fullRefresh }), /simulated disk failure/);
  assert.deepEqual(p.read(source), [{ id: 0 }, { id: 1 }]);
  assert.equal(await p.deliver('sink', source, () => assert.fail()), 0);
  database(checkpoint, (db) => db.exec('DROP TRIGGER stop_insert'));
  assert.equal((await p.run()).version, 2);
  assert.deepEqual(
    p.read('out').map((r) => r.id),
    [0, 1, 2, 3],
  );
});

test('a legacy single-blob checkpoint migrates only on successful commit', async (t) => {
  const checkpoint = join(temporary(t), 'state');
  let enabled = true;
  const p = new Pipeline('legacy', { checkpoint });
  const source = p.connect('source', counter(2), { expectations: [expect('gate', () => enabled, 'fail')] });
  await p.run();
  await p.deliver('sink', source, () => {});
  database(checkpoint, (db) => {
    const { layout, lengths, ...state } = deserialize(db.prepare('SELECT state FROM pipelines').get().state);
    state.rows = new Map([['source', [{ id: 0 }, { id: 1 }]]]);
    db.prepare('UPDATE pipelines SET state=?').run(serialize(state));
    db.exec('DROP TABLE row_pages');
  });
  enabled = false;
  await assert.rejects(p.run(), /gate/);
  assert.deepEqual(p.read(source), [{ id: 0 }, { id: 1 }]);
  enabled = true;
  await p.run();
  assert.deepEqual(
    p.read(source).map((r) => r.id),
    [0, 1, 2, 3],
  );
  assert.equal(await p.deliver('sink', source, (rs) => assert.deepEqual(rs, [{ id: 2 }, { id: 3 }])), 2);
  database(checkpoint, (db) => {
    const metadata = deserialize(db.prepare('SELECT state FROM pipelines').get().state);
    assert.equal(metadata.layout, 2);
    assert.equal(metadata.rows, undefined);
  });
});

test('paged delivery retries just the failed suffix after restart', async (t) => {
  const checkpoint = join(temporary(t), 'db');
  function open() {
    const p = new Pipeline('delivery', { checkpoint });
    const source = p.connect('src', counter(11));
    return { p, deliver: (cb) => p.deliver('sink', source, cb, { batchSize: 4 }) };
  }
  await open().p.run();
  const seen = [];
  await assert.rejects(
    open().deliver((rows) => {
      seen.push(rows.map((row) => row.id));
      if (rows[0].id === 4) throw new Error('interrupt');
    }),
    /interrupt/,
  );
  assert.equal(await open().deliver((rows) => seen.push(rows.map((row) => row.id))), 7);
  assert.deepEqual(seen, [
    [0, 1, 2, 3],
    [4, 5, 6, 7],
    [4, 5, 6, 7],
    [8, 9, 10],
  ]);
  assert.equal(await open().deliver(() => assert.fail()), 0);
});

test('delivery checks the committed stream and its upstream flows before writing', async (t) => {
  const checkpoint = join(temporary(t), 'db');
  function open({ id = 'orders', revision, once = false, omit = false, extra } = {}) {
    const p = new Pipeline('sales', { checkpoint, revision });
    const source = p.connect('raw', { ...counter(2), id });
    const merged = p.createStreamingTable('merged');
    p.appendFlow('current', merged, source, (rows) => rows, { once });
    if (!omit) p.appendFlow('history', merged, source, (rows) => rows.slice(0, 1), { once: true });
    if (extra) p.appendFlow(extra, merged, p.connect('late', counter(1)), (rows) => rows);
    const output = p.streamingTable('output', merged, (rows) => rows);
    return { p, source, output };
  }
  const initial = open();
  initial.p.streamingTable('audit', initial.source, (rows) => rows);
  await initial.p.run();

  const written = [];
  const write = (rows) => written.push(...rows);
  const changed = open({ id: 'returns' });
  await assert.rejects(
    changed.p.deliver('sink', changed.source, write),
    /Definition changed for dataset:raw/,
  );
  for (const options of [
    { id: 'returns' },
    { revision: '2' },
    { once: true },
    { omit: true },
    { extra: 'audit' },
  ]) {
    const { p, output } = open(options);
    await assert.rejects(p.deliver('sink', output, write), /Definition changed/);
  }
  assert.deepEqual(written, []);

  // A worker can omit the audit branch and declare a future flow before its first run.
  const worker = open({ extra: 'late-orders' });
  assert.equal(await worker.p.deliver('sink', worker.output, write), 3);
  assert.deepEqual(written, [{ id: 0 }, { id: 1 }, { id: 0 }]);
  const retry = open();
  assert.equal(await retry.p.deliver('sink', retry.output, write), 0);
});

test('a slower delivery cannot regress a concurrently acknowledged position', async (t) => {
  const checkpoint = join(temporary(t), 'db');
  function open() {
    const p = new Pipeline('racing', { checkpoint });
    const s = p.connect('input', counter(10));
    return { p, deliver: (write, batchSize) => p.deliver('target', s, write, { batchSize }) };
  }
  const first = open();
  await first.p.run();
  await assert.rejects(
    first.deliver(() => open().deliver(() => {}, 10), 2),
    /Delivery position changed/,
  );
  assert.equal(await open().deliver(() => assert.fail(), 2), 0);
});

test('incremental aggregation backfills, resumes and replays only new rows after a failed update', async (t) => {
  const checkpoint = join(temporary(t), 'db');
  const before = new Pipeline('agg', { checkpoint });
  before.connect('s', counter(9));
  await before.run();
  const seen = [];
  let fail = false;
  function open(count) {
    const p = new Pipeline('agg', { checkpoint });
    const source = p.connect('s', counter(count));
    const totals = p.aggregate(
      'totals',
      source,
      { sum: 0 },
      (acc, row) => {
        seen.push(row.id);
        if (fail) throw new Error('bad row');
        return { sum: acc.sum + row.id };
      },
      { batchSize: 4 },
    );
    p.materializedView('report', [totals], (rows) => rows);
    return p;
  }
  await open(2).run();
  assert.deepEqual(open(0).read('report'), [{ sum: 55 }]);
  assert.equal(seen.length, 11);
  await open(0).run();
  assert.equal(seen.length, 11);
  fail = true;
  await assert.rejects(open(2).run(), /bad row/);
  fail = false;
  await open(2).run();
  assert.deepEqual(seen.slice(-3), [11, 11, 12]);
  assert.deepEqual(open(0).read('totals'), [{ sum: 78 }]);
  await open(3).run({ fullRefresh: true });
  assert.deepEqual(open(0).read('totals'), [{ sum: 3 }]);
});

test('bounded JSON Lines ingestion resumes at byte boundaries and retains absolute line numbers', async (t) => {
  const dir = temporary(t);
  const checkpoint = join(dir, 'db');
  const file = join(dir, 'z.jsonl');
  const values = ['a'.repeat(65527) + '🌲', '東京', 'é', 'last'];
  writeFileSync(file, values.map((value) => JSON.stringify({ value })).join('\r\n\r\n'));
  function open() {
    const p = new Pipeline('files', { checkpoint });
    p.connect('rows', jsonFiles(dir, { batchSize: 2 }));
    return p;
  }
  assert.equal((await open().run()).hasMore, true);
  writeFileSync(join(dir, 'a.ndjson'), '{"value":"late"}');
  assert.equal((await open().run()).hasMore, true);
  assert.ok(!(await open().run()).hasMore);
  assert.deepEqual(
    open()
      .read('rows')
      .map((r) => r.value),
    [...values, 'late'],
  );
  writeFileSync(join(dir, 'bad.jsonl'), '{}\n{}\n\nbad');
  await open().run();
  await assert.rejects(open().run(), /bad.jsonl:4/);
  renameSync(join(dir, 'bad.jsonl'), join(dir, 'moved'));
  await assert.rejects(open().run(), /Missing partially consumed/);
  writeFileSync(join(dir, 'bad.jsonl'), '{}');
  await assert.rejects(open().run(), /Partially consumed file changed/);
});

test('bounded backfills retain the initial cutoff and each flow resumes independently', async (t) => {
  const checkpoint = join(temporary(t), 'db');
  const open = (count) => {
    const p = new Pipeline('backfill', { checkpoint });
    const source = p.connect('source', counter(count));
    const once = p.createStreamingTable('archive');
    p.appendFlow('copy', once, source, (rows) => rows, { once: true, batchSize: 3 });
    p.streamingTable('live', source, (rs) => rs, { batchSize: 4 });
    return p;
  };
  assert.ok((await open(10).run()).hasMore);
  assert.ok((await open(2).run()).hasMore);
  assert.ok((await open(0).run()).hasMore);
  assert.ok(!(await open(0).run()).hasMore);
  const p = open(0);
  assert.deepEqual(
    p.read('archive').map((r) => r.id),
    Array.from({ length: 10 }, (_, i) => i),
  );
  assert.deepEqual(
    p.read('live').map((r) => r.id),
    Array.from({ length: 12 }, (_, i) => i),
  );
});
