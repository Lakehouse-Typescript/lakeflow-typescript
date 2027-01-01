import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DatabaseSync } from 'node:sqlite';
import { join } from 'node:path';
import { deserialize, serialize } from 'node:v8';
import { Pipeline } from 'lakeflow';
import { temporary } from './temp.mjs';

function fixture(t) {
  const checkpoint = join(temporary(t), 'events.sqlite');
  const db = new DatabaseSync(checkpoint);
  t.after(() => db.close());
  return { checkpoint, db };
}

function source(events) {
  return {
    id: 'changes',
    read(cursor = 0) {
      return { rows: events.slice(cursor), cursor: events.length };
    },
  };
}

const options = { keys: ['id'], sequenceBy: (r) => r.seq, applyAsDeletes: (r) => r.deleted === true };

test('one late key reads only its history and writes only its materialization', async (t) => {
  const { checkpoint, db } = fixture(t);
  const events = Array.from({ length: 2500 }, (_, id) => ({ id, seq: 2 }));
  function open() {
    const p = new Pipeline('keys', { checkpoint });
    p.autoCdc('history', p.connect('feed', source(events)), { ...options, storedAs: 2 });
    return p;
  }
  await open().run();
  // Unrelated groups and historical source pages can be unreadable during an update.
  db.exec(`CREATE TABLE touched (ordinal INTEGER);
    UPDATE cdc_groups SET events=x'00',output=x'00' WHERE ordinal=0;
    UPDATE row_pages SET data=x'00' WHERE dataset='feed' AND end_row=1024;
    CREATE TRIGGER track AFTER UPDATE ON cdc_groups BEGIN INSERT INTO touched VALUES(NEW.ordinal); END;`);
  events.push({ id: 2499, seq: 1 });
  const result = await open().run();
  assert.equal(result.metrics[1].total, 2501);
  assert.equal(result.metrics[1].written, 2);
  assert.equal((await open().run()).metrics[1].written, 0);
  assert.deepEqual(
    db
      .prepare('SELECT ordinal FROM touched')
      .all()
      .map((r) => r.ordinal),
    [2499],
  );
  const state = deserialize(db.prepare('SELECT state FROM pipelines').get().state);
  assert.deepEqual(state.cursors.get('history'), { offset: 2501, first: 2 });
  assert.deepEqual(
    [...open().rows('history', { offset: 2499, batchSize: 1 })].map((row) => row.seq),
    [1, 2],
  );
});

for (const mode of ['memory', 'sqlite']) {
  test(`CDC downstream views see a detached overlay, including deleted and new keys in ${mode}`, async (t) => {
    const config = mode === 'sqlite' ? { checkpoint: fixture(t).checkpoint } : {};
    const p = new Pipeline('overlay', config);
    const events = [
      { id: 1, seq: 1 },
      { id: 2, seq: 1 },
      { id: 3, seq: 1 },
    ];
    const feed = p.connect('feed', source(events));
    const current = p.autoCdc('current', feed, options);
    let fail = false;
    p.materializedView('view', [current], (rows) => {
      const result = rows.map((r) => ({ id: r.id }));
      if (rows.length) rows[0].id = 99;
      if (fail) throw new Error('stop after CDC');
      return result;
    });
    await p.run();
    events.push({ id: 3, seq: 2 }, { id: 1, seq: 2, deleted: true }, { id: 4, seq: 1 });
    fail = true;
    await assert.rejects(p.run(), /stop after CDC/);
    assert.deepEqual(
      p.read(current).map((r) => r.id),
      [1, 2, 3],
    );
    fail = false;
    await p.run();
    assert.deepEqual(
      p.read('view').map((r) => r.id),
      [2, 3, 4],
    );
    events.push({ id: 1, seq: 3 });
    await p.run();
    assert.deepEqual(
      [...p.rows(current, { batchSize: 1 })].map((r) => r.id),
      [1, 2, 3, 4],
    );
    const scan = p.scan(current, { batchSize: 1 });
    scan.next();
    events.splice(0, events.length, { id: 7, seq: 5 });
    await p.run({ fullRefresh: true });
    assert.throws(() => scan.next(), /Checkpoint changed/);
    assert.deepEqual(p.read('view'), [{ id: 7 }]);
  });
}

test('an indexed cursor migrates atomically and retains earlier event decisions', async (t) => {
  const { checkpoint, db } = fixture(t);
  const events = [
    { id: 1, seq: 3 },
    { id: 2, seq: 3 },
  ];
  let calls = 0;
  const open = () => {
    const p = new Pipeline('legacy', { checkpoint });
    p.autoCdc('current', p.connect('feed', source(events)), {
      ...options,
      sequenceBy: (r) => {
        calls++;
        return r.seq;
      },
    });
    return p;
  };
  await open().run();
  const metadata = () => deserialize(db.prepare('SELECT state FROM pipelines').get().state);
  const state = metadata();
  state.layout = 2;
  delete state.keyed;
  const groups = new Map();
  for (const { group_key, ordinal } of db
    .prepare('SELECT group_key,ordinal FROM cdc_groups ORDER BY ordinal')
    .all())
    groups.set(group_key, { count: 1, events: [{ index: ordinal, at: 3, deleted: false }] });
  state.cursors.get('current').groups = groups;
  db.prepare('UPDATE pipelines SET state=?').run(serialize(state));
  db.prepare("INSERT INTO row_pages VALUES ('legacy','current',2,?)").run(serialize(events));
  db.exec(`DELETE FROM cdc_groups;
    CREATE TRIGGER fail BEFORE INSERT ON cdc_groups BEGIN SELECT RAISE(ABORT,'disk failure'); END;`);
  events.push({ id: 1, seq: 1, late: true });
  await assert.rejects(open().run(), /disk failure/);
  assert.equal(metadata().layout, 2);
  assert.deepEqual(open().read('current'), events.slice(0, 2));
  db.exec('DROP TRIGGER fail');
  await open().run();
  assert.equal(calls, 4);
  assert.deepEqual(open().read('current'), [
    { id: 1, seq: 3, late: true },
    { id: 2, seq: 3 },
  ]);
  assert.equal(metadata().layout, 3);
  assert.equal(metadata().cursors.get('current').groups, undefined);
  assert.equal(db.prepare("SELECT count(*) AS n FROM row_pages WHERE dataset='current'").get().n, 0);
});

test('a later CDC batch failure rolls back every key and leaves the cursor retryable', async (t) => {
  const { checkpoint, db } = fixture(t);
  const events = [{ id: 0, seq: 1 }];
  function open() {
    const p = new Pipeline('batches', { checkpoint });
    p.autoCdc('history', p.connect('feed', source(events)), { ...options, storedAs: 2 });
    return p;
  }
  await open().run();
  for (let id = 0; id < 135; id++) events.push({ id, seq: 2, value: id === 66 ? 'x'.repeat(600000) : '' });
  db.exec(`CREATE TRIGGER stop_batch BEFORE INSERT ON cdc_groups WHEN NEW.ordinal = 130
    BEGIN SELECT RAISE(ABORT, 'later batch failed'); END;`);
  await assert.rejects(open().run(), /later batch failed/);
  const stats = () => db.prepare('SELECT count(*) AS keys, sum(row_count) AS rows FROM cdc_groups').get();
  assert.deepEqual({ ...stats() }, { keys: 1, rows: 1 });
  db.exec('DROP TRIGGER stop_batch');
  await open().run();
  assert.deepEqual({ ...stats() }, { keys: 135, rows: 136 });
  assert.equal((await open().run()).metrics[1].written, 0);
});
