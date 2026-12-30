import assert from 'node:assert/strict';
import { join } from 'node:path';
import { test } from 'node:test';
import { expect, hudiChanges, Pipeline } from 'lakeflow';
import { temporary } from './temp.mjs';

const a = { id: 'a', amount: 9007199254740993n, city: 'Paris' };
const b = { id: 'b', amount: 2n, city: 'Oslo' };
const moved = { ...a, city: 'Tokyo' };
const stamp = '20261103123001420';
const history = [
  {
    rows: [a, b],
    changes: [
      [null, a],
      [null, b],
    ],
  },
  {
    rows: [moved, b],
    changes: [
      [a, null],
      [null, moved],
    ],
  },
  { rows: [moved], changes: [[b, null]] },
  { rows: [moved], changes: [] },
  { rows: [b], changes: [[moved, b]] },
];
const commits = history.map((_, i) => ({
  instant: String(BigInt(stamp) + BigInt(i)),
  completionTime: '20261103123456420',
  completedAtMs: Date.UTC(2026, 10, 3, 12, 34, 56, 420),
}));

function fixture() {
  const source = {
    location: 'memory:/shop',
    name: 'orders',
    count: 1,
    scans: [],
    reads: [],
    record: 'shop.orders_record',
    fields: ['id', 'amount', 'city'],
    async latest() {
      return reader(source.count);
    },
    async asOf(instant) {
      return reader(1 + commits.findIndex((c) => c.instant === instant));
    },
  };
  function reader(end) {
    const commit = commits[end - 1] ?? null;
    return {
      instant: commit?.instant,
      schema: { name: source.record, fields: source.fields.map((name) => ({ name })) },
      async *scan() {
        source.scans.push(end);
        yield* history[end - 1].rows;
      },
      async changePage({ after, maxCommits }) {
        let start = after === 'latest' ? end : 0;
        if (after?.commit) {
          start = 1 + commits.findIndex((c) => c.instant === after.commit.instant);
        }
        const until = Math.min(end, start + maxCommits);
        const cursor = { table: source.name, commit: commits[until - 1] ?? null };
        async function* changes() {
          for (let i = start; i < until; i++) {
            source.reads.push(i);
            for (const [before, after] of history[i].changes) {
              yield { instant: commits[i].instant, before, after };
            }
          }
        }
        return { cursor, commits: commits.slice(start, until), hasMore: until < end, changes: changes() };
      },
    };
  }
  return source;
}

for (const initial of ['history', 'snapshot']) {
  test(
    'Hudi ' + initial + ' resumes the staged endpoint after failure, page and writer changes',
    async (t) => {
      const checkpoint = join(temporary(t), 'orders.db');
      const table = fixture();
      function open(enabled = true) {
        const p = new Pipeline('orders', { checkpoint });
        const source = hudiChanges(table, { initial, keys: ['id'], batchSize: 1, maxCommits: 2 });
        const stream = p.connect('events', source, { expectations: [expect('gate', () => enabled, 'fail')] });
        p.autoCdc('current', stream, {
          keys: ['id'],
          sequenceBy: (r) => r._commit_version,
          applyAsDeletes: (r) => r._change_type === 'delete',
          except: ['_commit_timestamp', '_commit_version', '_change_type'],
        });
        return p;
      }
      let p = open(false);
      await assert.rejects(p.run(), /gate/);
      const state = [...table.reads],
        scans = [...table.scans];
      table.count = 4;
      // The Rust writer uses a new record name with identical fields.
      table.record = 'hoodie_record';
      p = open();
      assert.equal((await p.run()).hasMore, true);
      assert.deepEqual(p.read('current'), [a, b]);
      assert.deepEqual(table.reads, state);
      assert.deepEqual(table.scans, scans);
      p = open();
      assert.equal((await p.run()).hasMore, true);
      assert.deepEqual(p.read('current'), [moved]);
      assert.deepEqual(
        p.read('events').map((row) => [row._change_type, row._commit_version]),
        [
          ['insert', BigInt(stamp)],
          ['insert', BigInt(stamp)],
          ['update_postimage', BigInt(stamp) + 1n],
          ['delete', BigInt(stamp) + 2n],
        ],
      );
      assert.equal(p.read('events')[0]._commit_timestamp.getTime(), commits[0].completedAtMs);
      p = open();
      assert.equal((await p.run()).hasMore, undefined);
      assert.equal(p.read('events').length, 4);
      table.count = 5;
      p = open();
      await p.run();
      assert.deepEqual(p.read('current'), [b]);
      assert.deepEqual(table.reads, initial === 'snapshot' ? [1, 2, 3, 4] : [0, 1, 2, 3, 4]);
      p = open();
      assert.equal((await p.run()).metrics[0].written, 0);
      assert.deepEqual(p.read('current'), [b]);
    },
  );
}

test('Hudi identities survive an idle poll and include actual columns and the source location', async () => {
  const table = fixture();
  table.count = 0;
  const connector = hudiChanges(table, { keys: ['id'], initial: 'snapshot' });
  const start = await connector.read(undefined);
  assert.deepEqual(start.rows, []);
  table.count = 1;
  const first = await connector.read(start.cursor);
  const same = await connector.read(first.cursor);
  assert.deepEqual(same.rows, []);
  assert.equal(connector.snapshot(first.cursor), connector.snapshot(same.cursor));
  assert.notEqual(connector.snapshot(first.cursor), connector.snapshot(start.cursor));
  await assert.rejects(
    hudiChanges({ ...table, location: 'memory:/new' }, { keys: ['id'] }).read(first.cursor),
    /table or schema changed/,
  );
  table.fields.push('units');
  await assert.rejects(connector.read(first.cursor), /schema changed/);
  table.fields.push('_change_type');
  await assert.rejects(connector.read(undefined), /Reserved Hudi/);
});

test('Hudi rejects duplicate images per commit, invalid settings, missing keys and cancellation', async () => {
  const table = fixture();
  const source = hudiChanges(table, { keys: ['city'] });
  table.count = 5;
  const byCity = await source.read(undefined);
  assert.deepEqual(
    byCity.rows.slice(-2).map((r) => [r.city, r._change_type]),
    [
      ['Tokyo', 'delete'],
      ['Oslo', 'insert'],
    ],
  );
  const duplicate = fixture();
  duplicate.latest = async () => ({
    ...(await table.latest()),
    async *scan() {
      yield a;
      yield a;
    },
  });
  await assert.rejects(
    hudiChanges(duplicate, { keys: ['id'], initial: 'snapshot' }).read(undefined),
    /Duplicate Hudi key/,
  );
  for (const invalid of [{ keys: [] }, { initial: 'other' }, { maxCommits: 0 }, { batchSize: 1.2 }]) {
    assert.throws(() => hudiChanges(table, { keys: ['id'], ...invalid }));
  }
  await assert.rejects(hudiChanges(table, { keys: ['other'] }).read(undefined), /Missing Hudi key/);
  const stop = new AbortController();
  const pending = hudiChanges(table, { keys: ['id'], signal: stop.signal });
  const feed = await pending.openChanges(undefined);
  const stream = feed.rows[Symbol.asyncIterator]();
  assert.equal((await stream.next()).done, false);
  stop.abort(new Error('pause'));
  await assert.rejects(stream.next(), /pause/);
  await assert.rejects(pending.read(undefined), /pause/);
});
