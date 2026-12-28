import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { DatabaseSync } from 'node:sqlite';
import { createTable, s } from 'delta-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { defineSchema, required } from 'iceberg-typescript';
import { Pipeline } from 'lakeflow-typescript';
import { deltaChanges } from 'lakeflow-typescript/delta';
import { icebergChanges } from 'lakeflow-typescript/iceberg';
import { sharedDeltaChanges } from 'lakeflow-typescript/sharing';
import { temporary } from './temp.mjs';

for (const format of ['iceberg', 'delta']) {
  test(`${format} resumes a pinned bootstrap when the source advances, then follows the new commit`, async (t) => {
    const root = temporary(t);
    const path = join(root, 'source');
    const checkpoint = join(root, 'mirror.db');
    const rows = [{ id: 1 }, { id: 2 }, { id: 3 }];
    const table =
      format === 'iceberg'
        ? await (await LocalTable.create(path, defineSchema([required('id', 'int')]))).append(rows)
        : await createTable(path, s.struct({ id: s.integer() }), { rows, changeDataFeed: true });
    const open = (interrupt = false) => {
      const pipeline = new Pipeline('mirror', { checkpoint });
      const options = { keys: ['id'], initial: 'snapshot', batchSize: 2 };
      const source = format === 'iceberg' ? icebergChanges(path, options) : deltaChanges(path, options);
      const openFeed = source.openChanges;
      if (interrupt)
        source.openChanges = async (...args) => {
          const feed = await openFeed(...args);
          async function* partial() {
            for await (const row of feed.rows) {
              if (row.id === 3) throw new Error('source disconnected');
              yield row;
            }
          }
          return { ...feed, rows: partial() };
        };
      pipeline.connect('feed', source);
      return pipeline;
    };
    await assert.rejects(open(true).run(), /source disconnected/);
    const db = new DatabaseSync(checkpoint);
    assert.equal(db.prepare('SELECT received FROM feed_ranges').get().received, 2);
    db.exec(`CREATE TRIGGER keep_partial BEFORE DELETE ON feed_ranges WHEN OLD.complete=0
      BEGIN SELECT RAISE(ABORT, 'discarded a resumable range'); END;`);
    db.close();
    await table.append([{ id: 4 }]);
    const retry = await open().run();
    assert.equal(retry.hasMore, true);
    assert.equal(retry.metrics[0].written, 3);
    assert.deepEqual(
      open()
        .read('feed')
        .map((row) => row.id),
      [1, 2, 3],
    );
    assert.equal((await open().run()).metrics[0].written, 1);
    assert.deepEqual(
      open()
        .read('feed')
        .map((row) => row.id),
      [1, 2, 3, 4],
    );
  });

  test(`${format} stages a bounded prefix, resumes after exit, and publishes CDC and cursor together`, (t) => {
    const checkpoint = join(temporary(t), 'staging.db');
    const total = 2357;
    function run(phase) {
      const child = spawnSync(
        process.execPath,
        [
          fileURLToPath(new URL('./staging-worker.mjs', import.meta.url)),
          checkpoint,
          format,
          phase,
          String(total),
        ],
        { encoding: 'utf8' },
      );
      if (phase === 'reject') assert.match(child.stderr, /stop before publication/);
      else assert.equal(child.status, phase === 'interrupt' ? 42 : 0, child.stderr);
      return child.stdout.trim();
    }
    run('interrupt');
    const db = new DatabaseSync(checkpoint);
    t.after(() => db.close());
    const reader = new Pipeline('resume', { checkpoint });
    assert.throws(() => reader.read('feed'), /No committed/);
    const prefix = db.prepare('SELECT received, complete FROM feed_ranges').get();
    assert.equal(prefix.received, 1152);
    assert.equal(prefix.complete, 0);
    db.exec(`CREATE TRIGGER protect_prefix BEFORE INSERT ON feed_images WHEN NEW.pos < 1152
      BEGIN SELECT RAISE(ABORT, 'replayed prefix'); END;`);
    run('reject');
    assert.equal(db.prepare('SELECT complete FROM feed_ranges').get().complete, 1);
    assert.throws(() => reader.read('current'), /No committed/);
    assert.equal(run('cached'), JSON.stringify([total, total, 1]));
    assert.equal(db.prepare('SELECT COUNT(*) AS n FROM feed_images').get().n, 0);
    assert.equal(reader.read('count')[0].count, total);
    assert.deepEqual(
      [...reader.rows('current', { offset: 2354 })].map((r) => r.id),
      [2354, 2355, 2356],
    );
    assert.equal(run('normal'), '[0,0,1]');
  });

  test(`${format} bootstraps live rows in pages, then reconciles a cross-page rewrite`, async (t) => {
    const root = temporary(t);
    const path = join(root, 'source');
    const rows = Array.from({ length: 35 }, (_, id) => ({ id, status: 'new' }));
    const updated = [...rows.slice(0, 32), { id: 32, status: 'changed' }, { id: 66, status: 'added' }];
    const factory = () => {
      const pipeline = new Pipeline('mirror', { checkpoint: join(root, 'mirror.db') });
      const options = { keys: ['id'], initial: 'snapshot', batchSize: 4 };
      const input = format === 'iceberg' ? icebergChanges(path, options) : deltaChanges(path, options);
      const stream = pipeline.connect('feed', input);
      pipeline.autoCdc('current', stream, {
        keys: options.keys,
        sequenceBy: (r) => r._commit_version,
        applyAsDeletes: (r) => r._change_type === 'delete',
      });
      return pipeline;
    };
    const table =
      format === 'iceberg'
        ? await (
            await LocalTable.create(path, defineSchema([required('id', 'int'), required('status', 'string')]))
          ).append(rows)
        : await createTable(path, s.struct({ id: s.integer(), status: s.string() }), {
            rows,
            changeDataFeed: true,
          });
    assert.equal((await factory().run()).metrics[0].written, 35);
    if (format === 'iceberg') await table.replacePartitions(updated, { overwriteByRowFilter: true });
    else await table.overwrite(updated);
    assert.equal((await factory().run()).metrics[0].written, 4);
    assert.deepEqual(
      factory()
        .read('current')
        .map(({ id, status }) => ({ id, status })),
      updated,
    );
    assert.equal((await factory().run()).metrics[0].written, 0);
  });
}

test('expired Iceberg ancestry prevents publication of cached changes and allows a fresh bootstrap', async (t) => {
  const root = temporary(t);
  const path = join(root, 'source');
  const checkpoint = join(root, 'orders.db');
  let table = await LocalTable.create(path, defineSchema([required('id', 'int')]));
  table = await table.append([{ id: 1 }]);
  let fail = false;
  function open() {
    const pipeline = new Pipeline('mirror', { checkpoint });
    const feed = pipeline.connect(
      'feed',
      icebergChanges(path, { keys: ['id'], initial: 'snapshot', batchSize: 1 }),
    );
    pipeline.aggregate('totals', feed, { count: 0 }, ({ count }) => {
      if (fail) throw new Error('failed downstream');
      return { count: count + 1 };
    });
    return pipeline;
  }
  await open().run();
  table = await table.append([{ id: 2 }]);
  fail = true;
  await assert.rejects(open().run(), /failed downstream/);
  fail = false;
  await table.expireSnapshots({ olderThan: Date.now() + 1000 });
  await assert.rejects(open().run(), /retained ancestor/);
  assert.deepEqual(open().read('totals'), [{ count: 1 }]);
  await open().run({ fullRefresh: true });
  assert.deepEqual(open().read('totals'), [{ count: 2 }]);
});

test('late and repeated keys crossing CDC pages reuse pending histories and reject duplicate feed images', async (t) => {
  const checkpoint = join(temporary(t), 'pages.db');
  let duplicate = false;
  let end = 1;
  const client = {
    getTable: async () => ({ id: 'source' }),
    getTableVersion: async () => end,
    async *changes(_, { startingVersion, endingVersion }) {
      for (let version = startingVersion; version <= endingVersion; version++) {
        for (let id = 0; id < 1050; id++)
          yield {
            id,
            _commit_version: BigInt(version),
            _change_type: 'insert',
            _commit_timestamp: new Date(version),
          };
        if (duplicate)
          yield {
            id: 0,
            _commit_version: BigInt(version),
            _change_type: 'insert',
            _commit_timestamp: new Date(version),
          };
      }
    },
  };
  function open() {
    const pipeline = new Pipeline('test', { checkpoint });
    const stream = pipeline.connect(
      'feed',
      sharedDeltaChanges(client, { share: 'a', schema: 'b', name: 'c' }, { keys: ['id'], batchSize: 250 }),
    );
    const current = pipeline.autoCdc('current', stream, {
      keys: ['id'],
      sequenceBy: (r) => r._commit_version,
    });
    pipeline.materializedView('view', [current], (rows) => rows.map((r) => ({ id: r.id })));
    return pipeline;
  }
  const update = await open().run();
  assert.equal(update.metrics[1].written, 1050);
  assert.equal(open().read('view').length, 1050);
  end = 3;
  assert.equal((await open().run()).metrics[1].written, 1050);
  assert.equal(open().read('current')[0]._commit_version, 3n);
  assert.equal((await open().run({ fullRefresh: true })).metrics[1].total, 1050);
  end = 4;
  duplicate = true;
  await assert.rejects(open().run(), /Duplicate Delta key/);
  assert.equal(open().read('current')[0]._commit_version, 3n);
});
