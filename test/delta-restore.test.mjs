import assert from 'node:assert/strict';
import { cp, rename } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, openTable, s } from 'delta-typescript';
import { Pipeline } from 'lakeflow-typescript';
import { deltaChanges } from 'lakeflow-typescript/delta';
import { temporary } from './temp.mjs';

async function fork(t, initial) {
  const root = temporary(t);
  const path = join(root, 'orders');
  const backup = join(root, 'backup');
  const original = await createTable(path, s.struct({ id: s.integer() }), {
    rows: [{ id: 1 }],
    changeDataFeed: true,
  });
  await cp(path, backup, { recursive: true });
  const table = await original.append([{ id: 2 }]);
  function open(fail = false) {
    const p = new Pipeline('sales', { checkpoint: join(root, 'sales.sqlite') });
    const feed = p.connect('feed', deltaChanges(path, { keys: ['id'], initial, batchSize: 1 }));
    p.materializedView('report', [feed], (rows) => {
      if (fail) throw new Error('report failed');
      return rows.map(({ id }) => ({ id }));
    });
    return p;
  }
  async function restore() {
    await rename(path, join(root, 'prior'));
    await rename(backup, path);
    const restored = await (await openTable(path)).append([{ id: 3 }]);
    assert.equal(restored.version, table.version);
    assert.equal(restored.metadata.id, table.metadata.id);
    return restored;
  }
  return { open, restore, path };
}

for (const initial of ['history', 'snapshot']) {
  test(
    'local Delta verifies the committed ' + initial + ' cursor before accepting new versions',
    async (t) => {
      const { open, restore } = await fork(t, initial);
      await open().run();
      const restored = await restore();
      await assert.rejects(open().run(), /Delta.*full refresh/);
      await restored.append([{ id: 4 }]);
      await assert.rejects(open().run(), /Delta.*full refresh/);
      assert.deepEqual(open().read('report'), [{ id: 1 }, { id: 2 }]);
      await open().run({ fullRefresh: true });
      assert.deepEqual(open().read('report'), [{ id: 1 }, { id: 3 }, { id: 4 }]);
      assert.equal((await open().run()).metrics[0].written, 0);
    },
  );

  test('a Delta ' + initial + ' retry replaces staged images from a different copy', async (t) => {
    const { open, restore } = await fork(t, initial);
    await assert.rejects(open(true).run(), /report failed/);
    const restored = await restore();
    await restored.append([{ id: 4 }]);
    assert.equal((await open().run()).hasMore, true);
    assert.deepEqual(open().read('report'), [{ id: 1 }, { id: 3 }]);
    await open().run();
    assert.deepEqual(open().read('report'), [{ id: 1 }, { id: 3 }, { id: 4 }]);
  });
}

for (const staged of [true, false]) {
  test('Delta histories can diverge and end at the same empty snapshot, staged=' + staged, async (t) => {
    const { open, restore, path } = await fork(t, 'history');
    await (await openTable(path)).overwrite([]);
    await (await openTable(path)).setProperties({ owner: 'sales' });
    if (staged) await assert.rejects(open(true).run(), /report failed/);
    else {
      await open().run();
      assert.equal((await open().run()).metrics[0].written, 0);
    }
    const other = await restore();
    await other.overwrite([]);
    // Both copies share the same final metadata-only commit.
    const commit = join('_delta_log', '00000000000000000003.json');
    await cp(join(path, '..', 'prior', commit), join(path, commit));
    assert.equal((await openTable(path)).files().length, 0);
    if (staged) await open().run();
    else {
      await assert.rejects(open().run(), /Delta.*full refresh/);
      await open().run({ fullRefresh: true });
    }
    assert.deepEqual(open().read('report'), [{ id: 1 }, { id: 3 }, { id: 1 }, { id: 3 }]);
  });
}

test('a local Delta reader requires proof of its saved snapshot before replay', async (t) => {
  const { path } = await fork(t, 'history');
  const source = deltaChanges(path, 0n);
  const { cursor } = await source.read();
  const { tableId, version } = cursor;
  await assert.rejects(source.read({ tableId, version }), /Delta.*full refresh/);
  assert.deepEqual((await source.read(cursor)).rows, []);
});

test('a Delta checkpoint preserves proof and a new snapshot can start after log retention', async (t) => {
  const { path } = await fork(t, 'history');
  const history = deltaChanges(path, { keys: ['id'] });
  const { cursor } = await history.read();
  await (await openTable(path)).checkpoint();
  assert.deepEqual((await history.read(cursor)).cursor, cursor);
  const first = join(path, '_delta_log', '00000000000000000000.json');
  await rename(first, first + '.expired');
  await assert.rejects(history.read(cursor), /Restore Delta commit 0/);
  const snapshot = deltaChanges(path, { keys: ['id'], initial: 'snapshot' });
  const batch = await snapshot.read();
  assert.deepEqual(batch.rows.map(({ id }) => id).sort(), [1, 2]);
  assert.deepEqual((await snapshot.read(batch.cursor)).rows, []);
});
