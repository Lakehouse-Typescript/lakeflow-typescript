import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdir, mkdtemp, rm, readFile, writeFile, utimes, access } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { promisify } from 'node:util';
import { test } from 'node:test';
import { createTable, openTable, s } from 'delta-typescript';
import { defineSchema, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { planMaintenance, applyMaintenance, fromOptima, StalePlanError } from 'lakeflow/pilot';

async function fixture(t, format, values = [4, 1, 3, 2], options = {}) {
  const root = await mkdtemp(join(tmpdir(), 'lakepilot-test-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const path = join(root, 'orders');
  let table =
    format === 'iceberg'
      ? await LocalTable.create(path, defineSchema([required('id', 'int')]), options)
      : await createTable(path, s.struct({ id: s.integer().nullable() }), options);
  for (const id of values) {
    table = await table.append([{ id }]);
  }
  const open = () => (format === 'iceberg' ? LocalTable.open(path) : openTable(path));
  return { root, table, target: { format, path }, open };
}
async function readIds(table) {
  const rows = [];
  for await (const row of table.scan()) {
    rows.push(row.id);
  }
  return rows;
}
const action = (p, k) => p.actions.find((a) => a.kind === k);
const roundtrip = (plan) => JSON.parse(JSON.stringify(plan));

for (const format of ['iceberg', 'delta']) {
  test(`${format} plans respect thresholds and the rewrite byte ceiling`, async (t) => {
    const { target, table, open } = await fixture(t, format);
    assert.equal(action(await planMaintenance(target), 'compact'), undefined);
    const plan = await planMaintenance(target, { minFiles: 2, maxRewriteBytes: 1 });
    assert.equal(action(plan, 'compact'), undefined);
    assert.match(plan.notes[0], /maxRewriteBytes/);
    assert.equal(plan.before.files, 4);
    assert.deepEqual(await readIds(await open()), await readIds(table));
    await assert.rejects(() => applyMaintenance(plan, { action: 'compact' }), /absent/);
    await assert.rejects(() => planMaintenance(target, { minFiles: 1 }), /minFiles/);
    await assert.rejects(() => planMaintenance(target, { retentionHours: 167 }), /retentionHours/);
    await assert.rejects(() => planMaintenance(target, { clusterBy: ['id', 'id'] }), /distinct/);
  });
  test(`${format} compaction preserves duplicates and rejects a replay`, async (t) => {
    const { target, open } = await fixture(t, format, [4, 1, 4, 2]);
    const plan = await planMaintenance(target, { minFiles: 2 });
    assert.equal(action(plan, 'compact').inputFiles, 4);
    const result = await applyMaintenance(roundtrip(plan), { action: 'compact' });
    assert.equal(result.changed, true);
    assert.equal(result.after.files, 1);
    assert.deepEqual((await readIds(await open())).sort(), [1, 2, 4, 4]);
    await assert.rejects(() => applyMaintenance(plan, { action: 'compact' }), StalePlanError);
  });
  test(`${format} rejects changes to the preview and a concurrent append`, async (t) => {
    const { target, table, open } = await fixture(t, format);
    const plan = await planMaintenance(target, { minFiles: 2 });
    const edited = roundtrip(plan);
    edited.actions[0].inputFiles = 1;
    await assert.rejects(() => applyMaintenance(edited, { action: 'compact' }), StalePlanError);
    await assert.rejects(
      () => applyMaintenance({ ...plan, plannedAt: 1 }, { action: 'compact' }),
      StalePlanError,
    );
    await table.append([{ id: 5 }]);
    await assert.rejects(() => applyMaintenance(plan, { action: 'compact' }), StalePlanError);
    assert.deepEqual((await readIds(await open())).sort(), [1, 2, 3, 4, 5]);
  });
}
test('Iceberg writes partition statistics, invalidating older plans even on the same snapshot', async (t) => {
  const { target, open } = await fixture(t, 'iceberg');
  const plan = await planMaintenance(target, { minFiles: 3 });
  const result = await applyMaintenance(plan, { action: 'stats' });
  assert.equal(result.changed, true);
  assert.equal(result.before.version, result.after.version);
  assert.equal((await (await open()).readPartitionStatistics())[0].data_record_count, 4n);
  assert.equal(action(await planMaintenance(target), 'stats'), undefined);
  await assert.rejects(() => applyMaintenance(plan, { action: 'compact' }), StalePlanError);
});
test('Iceberg Z-order clustering handles explicit columns and avoids a redundant second rewrite', async (t) => {
  const { target, open } = await fixture(t, 'iceberg');
  const options = { clusterBy: ['id'] };
  const plan = await planMaintenance(target, options);
  assert.equal(action(plan, 'cluster').strategy, 'z-order');
  await applyMaintenance(plan, { action: 'cluster' });
  assert.deepEqual(await readIds(await open()), [1, 2, 3, 4]);
  assert.equal(action(await planMaintenance(target, options), 'cluster'), undefined);
});
test('Iceberg expiration keeps tagged history and the requested latest snapshots', async (t) => {
  const { target, table, open } = await fixture(t, 'iceberg');
  const history = table.metadata.snapshots;
  const first = history[0]['snapshot-id'];
  await table.setRef('audit', first, 'tag');
  const now = Date.now();
  t.mock.method(Date, 'now', () => now + 10 * 86_400_000);
  assert.equal(action(await planMaintenance(target), 'expire'), undefined);
  const plan = await planMaintenance(target, { cleanup: true });
  assert.deepEqual(action(plan, 'expire').snapshotIds, [String(history[1]['snapshot-id'])]);
  await assert.rejects(() => applyMaintenance(plan, { action: 'expire' }), /allowCleanup/);
  const result = await applyMaintenance(plan, { action: 'expire', allowCleanup: true });
  assert.equal(result.changed, true);
  const next = await open();
  assert.equal(next.metadata.snapshots.length, 3);
  assert.equal(next.metadata.refs.audit['snapshot-id'], first);
  assert.deepEqual((await readIds(next)).sort(), [1, 2, 3, 4]);
});
test('Delta clustering previews the protocol upgrade separately, then sorts files', async (t) => {
  const { target, open } = await fixture(t, 'delta');
  const options = { clusterBy: ['id'] };
  const plan = await planMaintenance(target, options);
  assert.equal(action(plan, 'configure-clustering').upgradesProtocol, true);
  await assert.rejects(
    () => applyMaintenance(plan, { action: 'configure-clustering' }),
    /allowProtocolChange/,
  );
  await applyMaintenance(plan, { action: 'configure-clustering', allowProtocolChange: true });
  const second = await planMaintenance(target, options);
  assert.deepEqual(action(second, 'cluster').columns, ['id']);
  await applyMaintenance(second, { action: 'cluster' });
  const final = await open();
  assert.deepEqual(final.clusteringColumns, [['id']]);
  assert.deepEqual(await readIds(final), [1, 2, 3, 4]);
  assert.equal(action(await planMaintenance(target, options), 'cluster'), undefined);
});
test('Delta skips isolated partitions and avoids incompatible clustering', async (t) => {
  const { target } = await fixture(t, 'delta', [1, 2, 3], { partitionBy: ['id'] });
  const plan = await planMaintenance(target, { minFiles: 2, clusterBy: ['id'] });
  assert.equal(action(plan, 'compact'), undefined);
  assert.equal(action(plan, 'configure-clustering'), undefined);
  assert.match(plan.notes[0], /unpartitioned/);
});

test('Delta rechecks the new clustering key on previously sorted files', async (t) => {
  const path = await mkdtemp(join(tmpdir(), 'lakepilot-recluster-'));
  t.after(() => rm(path, { recursive: true, force: true }));
  const target = { format: 'delta', path };
  const schema = s.struct({ id: s.integer(), amount: s.decimal(28, 2).nullable(), city: s.string() });
  const rows = [
    { id: 1, amount: '10000000000000000000.02', city: 'Oslo' },
    { id: 2, amount: '10000000000000000000.01', city: 'Oslo' },
    { id: 3, amount: null, city: 'Oslo' },
    { id: 4, amount: '2.00', city: '𐀀' },
    { id: 5, amount: '2.00', city: '' },
  ];
  const initial = await createTable(path, schema, { rows });
  const sorted = await (await initial.setClusteringColumns(['id'])).optimize();
  assert.equal(sorted.files().length, 1);
  const options = { clusterBy: ['amount', 'city'], maxRowsPerFile: rows.length };
  await applyMaintenance(await planMaintenance(target, options), { action: 'configure-clustering' });
  const before = await openTable(path);
  assert.equal(before.files()[0].path, sorted.files()[0].path);
  const plan = await planMaintenance(target, options);
  assert.deepEqual(action(plan, 'cluster').columns, options.clusterBy);
  assert.equal((await openTable(path)).version, before.version);
  assert.equal(action(await planMaintenance(target, { maxRowsPerFile: 4 }), 'cluster'), undefined);
  const result = await applyMaintenance(roundtrip(plan), { action: 'cluster' });
  assert.equal(result.changed, true);
  assert.deepEqual(await readIds(await openTable(path)), [3, 5, 4, 2, 1]);
  assert.equal(action(await planMaintenance(target, options), 'cluster'), undefined);
});

for (const stats of [true, false]) {
  test('Delta singleton clustering respects exact row and byte limits, stats=' + stats, async (t) => {
    const { table, target, open } = await fixture(t, 'delta', []);
    const initial = await table.append([{ id: 3 }, { id: 2 }, { id: 1 }]);
    const current = await initial.setClusteringColumns(['id']);
    if (!stats) {
      const log = join(target.path, '_delta_log', String(initial.version).padStart(20, '0') + '.json');
      const entries = (await readFile(log, 'utf8'))
        .trim()
        .split('\n')
        .map((line) => JSON.parse(line));
      for (const entry of entries) if (entry.add) delete entry.add.stats;
      await writeFile(log, entries.map((entry) => JSON.stringify(entry)).join('\n') + '\n');
    }
    const bytes = Number(current.files()[0].size);
    const plan = (maxRowsPerFile, maxRewriteBytes = bytes) =>
      planMaintenance(target, { maxRowsPerFile, maxRewriteBytes });
    const limited = await plan(2);
    assert.equal(!!action(limited, 'stats'), !stats);
    assert.equal(action(limited, 'cluster'), undefined);
    assert.equal(action(await plan(3, bytes - 1), 'cluster'), undefined);
    const allowed = await plan(3);
    assert.equal(action(allowed, 'cluster').inputBytes, bytes);
    await applyMaintenance(allowed, { action: 'cluster' });
    assert.deepEqual(await readIds(await open()), [1, 2, 3]);
    assert.equal(action(await planMaintenance(target), 'cluster'), undefined);
  });
}

test('Delta checks clustering within each file and respects the ordinary compaction threshold', async (t) => {
  const { target, table } = await fixture(t, 'delta', []);
  const first = await table.append([{ id: 4 }, { id: 3 }]);
  const second = await first.append([{ id: 2 }, { id: 1 }]);
  const sorted = await (await second.setClusteringColumns(['id'])).optimize({ maxRowsPerFile: 2 });
  assert.equal(sorted.files().length, 2);
  assert.deepEqual(await readIds(sorted), [3, 4, 1, 2]);
  assert.equal(action(await planMaintenance(target, { minFiles: 3 }), 'cluster'), undefined);
  assert.ok(action(await planMaintenance(target, { minFiles: 2 }), 'cluster'));
});
test('Delta reports exact visible row and null counts without changing the version', async (t) => {
  const { target } = await fixture(t, 'delta', [2, 3, null]);
  const plan = await planMaintenance(target, { analyze: true });
  const result = await applyMaintenance(plan, { action: 'stats' });
  assert.equal(result.changed, false);
  assert.deepEqual(result.statistics, { rows: '3', nullCounts: { id: '1' } });
});
test('Delta vacuum requires confirmation, rejects changed candidates and leaves fresh files alone', async (t) => {
  const { target, open } = await fixture(t, 'delta');
  const old = join(target.path, 'unused.parquet');
  const fresh = join(target.path, 'recent.parquet');
  const then = new Date(Date.now() - 9 * 86_400_000);
  await writeFile(old, 'unused');
  await utimes(old, then, then);
  await writeFile(fresh, 'recent');
  assert.equal(action(await planMaintenance(target), 'vacuum'), undefined);
  const plan = await planMaintenance(target, { cleanup: true });
  assert.deepEqual(
    action(plan, 'vacuum').candidates.map((c) => c.path),
    ['unused.parquet'],
  );
  await assert.rejects(() => applyMaintenance(plan, { action: 'vacuum' }), /allowCleanup/);
  await writeFile(old, 'changed');
  await utimes(old, then, then);
  const options = { action: 'vacuum', allowCleanup: true };
  await assert.rejects(() => applyMaintenance(plan, options), StalePlanError);
  const result = await applyMaintenance(await planMaintenance(target, { cleanup: true }), options);
  assert.deepEqual(result.deleted, ['unused.parquet']);
  await assert.rejects(access(old), { code: 'ENOENT' });
  await access(fresh);
  assert.deepEqual((await readIds(await open())).sort(), [1, 2, 3, 4]);
});
test('Delta defers vacuum during review, warns about layout changes and keeps SQLite files intact', async (t) => {
  const { target } = await fixture(t, 'delta');
  const then = new Date(Date.now() - 10 * 86_400_000);
  for (const file of ['old.parquet', 'branches.sqlite', 'ingest.sqlite.lock', 'ingest.sqlite-wal']) {
    const path = join(target.path, file);
    await writeFile(path, 'test');
    await utimes(path, then, then);
  }
  const options = { minFiles: 2, cleanup: true, clusterBy: ['id'], analyze: true };
  const initial = await planMaintenance(target, options);
  const guard = join(target.path, '_lakebranch');
  await mkdir(guard);
  await writeFile(join(guard, 'review.json'), '{}');
  const during = await planMaintenance(target, options);
  assert.deepEqual(
    during.actions.map((a) => a.kind),
    ['configure-clustering', 'compact', 'stats'],
  );
  assert.match(during.notes[0], /Lakebranch/);
  await assert.rejects(applyMaintenance(initial, { action: 'vacuum', allowCleanup: true }), StalePlanError);
  await applyMaintenance(during, { action: 'compact' });
  await rm(join(guard, 'review.json'));
  const released = await planMaintenance(target, options);
  assert.equal(action(released, 'compact'), undefined);
  const result = await applyMaintenance(released, { action: 'vacuum', allowCleanup: true });
  assert.deepEqual(result.deleted, ['old.parquet']);
  for (const file of ['branches.sqlite', 'ingest.sqlite.lock', 'ingest.sqlite-wal']) {
    await access(join(target.path, file));
  }
});

test('Iceberg keeps review ancestors available and warns about conflicting compaction', async (t) => {
  const { table, target } = await fixture(t, 'iceberg');
  const ref = 'lakebranch_' + 'a'.repeat(32);
  let current = await table.setRef(ref, table.currentSnapshot()['snapshot-id'], 'branch', {
    maxSnapshotAgeMs: 9223372036854775807n,
    maxRefAgeMs: 9223372036854775807n,
  });
  for (const id of [5, 6, 7]) {
    current = await current.append([{ id }], { branch: ref });
  }
  const now = Date.now();
  t.mock.method(Date, 'now', () => now + 10 * 86_400_000);
  const options = { minFiles: 2, cleanup: true };
  const during = await planMaintenance(target, options);
  assert.equal(action(during, 'expire'), undefined);
  assert.ok(action(during, 'compact'));
  assert.match(during.notes[0], /Lakebranch/);
  await current.removeRef(ref);
  const after = await planMaintenance(target, options);
  assert.ok(action(after, 'compact'));
  assert.ok(action(after, 'expire'));
});

test('Optima considers active-version profiles for this table and favors frequent learned columns', async (t) => {
  const { target } = await fixture(t, 'iceberg');
  const { before } = await planMaintenance(target);
  const source = { format: 'iceberg', version: before.version, bytes: 100, bytesSelected: 90 };
  const db = {
    tables: () => [
      {
        name: 'orders',
        columns: ['id'],
        source,
        structures: [
          { expression: 'id', uses: 4 },
          { expression: 'UPPER(id)', uses: 5 },
        ],
      },
    ],
    history: () =>
      Array.from({ length: 4 }, () => ({
        scans: [
          { table: 'orders', source },
          { table: 'other', source },
          { table: 'orders', source: { ...source, version: 'old' } },
        ],
      })),
  };
  const workload = fromOptima(db, 'orders');
  assert.deepEqual(workload.columns, ['id']);
  assert.equal(workload.scans, 4);
  assert.equal(workload.bytesSelected, 360);
  const plan = await planMaintenance(target, { workload, minFiles: 3 });
  assert.deepEqual(action(plan, 'cluster').columns, ['id']);
  const old = await planMaintenance(target, { workload: { ...workload, version: 'old' }, minFiles: 3 });
  assert.equal(action(old, 'cluster'), undefined);
  assert.equal(action(old, 'compact').inputFiles, 4);
});
test('CLI reads a saved preview and applies one reviewed action', async (t) => {
  const { target, root } = await fixture(t, 'delta');
  const run = async (...args) =>
    (await promisify(execFile)(process.execPath, ['dist/cli.js', 'pilot', ...args])).stdout;
  assert.match(await run('--help'), /--allow-cleanup/);
  assert.match(await run('--version'), /^0\.1\.0/);
  const file = join(root, 'review.json');
  const preview = await run('plan', 'delta', target.path, '--min-files', '2');
  assert.equal(JSON.parse(preview).before.files, 4);
  await writeFile(file, preview);
  assert.equal(JSON.parse(await run('apply', file, '--action', 'compact')).after.files, 1);
  await assert.rejects(() => run('apply', file, '--action', 'compact'), /fresh plan/);
});
