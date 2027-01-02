import assert from 'node:assert/strict';
import { cp, mkdtemp, rename, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, FileStorage, openTable, s } from 'delta-typescript';
import { applyMaintenance, planMaintenance, StalePlanError } from 'lakeflow/pilot';

async function forks(t, options = {}, schema = s.struct({ id: s.integer() })) {
  const root = await mkdtemp(join(tmpdir(), 'lakepilot-restore-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const target = { format: 'delta', path: join(root, 'orders') };
  const backup = join(root, 'backup');
  const original = await createTable(target.path, schema, options);
  await cp(target.path, backup, { recursive: true });
  const replacement = await openTable(backup);
  const restore = async () => {
    await rename(target.path, join(root, 'old'));
    await rename(backup, target.path);
  };
  return { original, replacement, target, backup, restore };
}

test('Delta compaction approval stays with the reviewed files after a same-version restore', async (t) => {
  const { original, replacement, target, restore } = await forks(t);
  const append = async (table, ids) => {
    for (const id of ids) {
      table = await table.append([{ id }]);
    }
  };
  await append(original, [1, 2, 3]);
  await append(replacement, [4, 5, 6]);
  const options = { minFiles: 3 };
  const plan = await planMaintenance(target, options);
  await restore();
  const fresh = await planMaintenance(target, options);
  assert.deepEqual({ ...plan.before, revision: fresh.before.revision }, fresh.before);
  assert.deepEqual(plan.actions, fresh.actions);
  await assert.rejects(applyMaintenance(plan, { action: 'compact' }), StalePlanError);
  assert.equal((await openTable(target.path)).version, 3n);
  const result = await applyMaintenance(fresh, { action: 'compact' });
  assert.equal(result.after.files, 1);
  assert.deepEqual(result.after, (await planMaintenance(target)).before);
  const compacted = await openTable(target.path);
  assert.deepEqual(await compacted.read(), [{ id: 4 }, { id: 5 }, { id: 6 }]);
});

test('Delta detects a different clustering key with the same files, metadata and protocol', async (t) => {
  const { original, replacement, target, restore } = await forks(
    t,
    { rows: [{ id: 1, amount: 2 }] },
    s.struct({ id: s.integer(), amount: s.integer() }),
  );
  const a = await original.setClusteringColumns(['id']);
  const b = await replacement.setClusteringColumns(['amount']);
  assert.deepEqual(a.metadata, b.metadata);
  assert.deepEqual(a.protocol, b.protocol);
  assert.deepEqual(a.files(), b.files());
  const options = { analyze: true, maxRewriteBytes: 1 };
  const plan = await planMaintenance(target, options);
  await restore();
  const fresh = await planMaintenance(target, options);
  assert.deepEqual(plan.actions, fresh.actions);
  await assert.rejects(applyMaintenance(plan, { action: 'stats' }), StalePlanError);
});

test('Delta distinguishes deletion vectors on the same file and accepts a checkpoint of that snapshot', async (t) => {
  const { original, replacement, target, restore } = await forks(t, {
    rows: [{ id: 1 }, { id: 2 }, { id: 3 }],
    deletionVectors: true,
    rowTracking: true,
  });
  const a = await original.delete({ where: (row) => row.id === 1 });
  const b = await replacement.delete({ where: (row) => row.id === 2 });
  assert.equal(a.files()[0].path, b.files()[0].path);
  assert.notDeepEqual(a.files()[0].deletionVector, b.files()[0].deletionVector);
  const plan = await planMaintenance(target, { analyze: true });
  await a.checkpoint();
  const result = await applyMaintenance(JSON.parse(JSON.stringify(plan)), { action: 'stats' });
  assert.equal(result.statistics.rows, '2');
  await restore();
  await assert.rejects(applyMaintenance(plan, { action: 'stats' }), StalePlanError);
});

test('Delta reopens the log if table properties change during approval verification', async (t) => {
  const { original, replacement, target, backup } = await forks(t, { rows: [{ id: 1 }] });
  await original.setProperties({ owner: 'team-a' });
  await replacement.setProperties({ owner: 'team-b' });
  const plan = await planMaintenance(target, { analyze: true });
  const list = FileStorage.prototype.list;
  let restored = false;
  t.mock.method(FileStorage.prototype, 'list', async function (directory) {
    if (directory === '_lakebranch' && !restored) {
      // Simulate an in-place restore after the preview loaded its snapshot.
      await cp(join(backup, '_delta_log'), join(target.path, '_delta_log'), {
        recursive: true,
      });
      restored = true;
    }
    return list.call(this, directory);
  });
  await assert.rejects(applyMaintenance(plan, { action: 'stats' }), StalePlanError);
  assert.equal(restored, true);
  assert.equal((await openTable(target.path)).metadata.configuration.owner, 'team-b');
});

test('Delta approvals with a version-only revision require a fresh preview', async (t) => {
  const { target } = await forks(t, { rows: [{ id: 1 }] });
  const plan = await planMaintenance(target, { analyze: true });
  plan.before.revision = plan.before.version;
  await assert.rejects(applyMaintenance(plan, { action: 'stats' }), StalePlanError);
});
