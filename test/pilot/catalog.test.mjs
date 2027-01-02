import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { promisify } from 'node:util';
import { bearerToken, createSQLiteCatalogServer } from 'iceberg-catalog';
import { defineSchema, required } from 'iceberg-typescript';
import { RestCatalog } from 'iceberg-typescript/rest';
import { planMaintenance, applyMaintenance, StalePlanError, planSnapshotMaintenance } from 'lakeflow/pilot';

async function setup(t) {
  const root = await mkdtemp(join(tmpdir(), 'lakepilot-rest-'));
  const token = randomUUID();
  const server = await createSQLiteCatalogServer({
    database: join(root, 'catalog.sqlite'),
    warehouse: join(root, 'warehouse'),
    authenticate: bearerToken(token),
    logger: () => {},
  });
  t.after(async () => {
    await server.close();
    await rm(root, { recursive: true, force: true });
  });
  const { port } = await server.listen(0, '127.0.0.1');
  const url = 'http://127.0.0.1:' + port;
  const catalog = await RestCatalog.connect(url, {
    token,
    allowLocalFileIO: true,
    metadataLocationGuard: (location) => ({
      type: 'assert-metadata-location',
      'metadata-location': location,
    }),
  });
  const identifier = { namespace: ['retail'], name: 'orders' };
  const target = { format: 'iceberg', identifier };
  await catalog.createNamespace(identifier.namespace);
  let table = await catalog.createTable(identifier, defineSchema([required('id', 'int')]));
  for (const id of [3, 1, 2]) {
    table = await table.append([{ id }]);
  }
  const read = async () => Array.fromAsync((await catalog.loadTable(identifier)).scan(), (row) => row.id);
  return { catalog, token, url, identifier, target, root, read };
}

test('REST compaction, statistics and clustering use a live authenticated catalog', async (t) => {
  const { catalog, target, token, read } = await setup(t);
  const plan = await planMaintenance(target, { catalog, minFiles: 2 });
  const json = JSON.stringify(plan);
  assert.equal(json.includes(token), false);
  assert.deepEqual(plan.target, target);
  await assert.rejects(applyMaintenance(plan, { action: 'compact' }), /REST catalog/);
  const compact = await applyMaintenance(JSON.parse(json), { catalog, action: 'compact' });
  assert.equal(compact.before.files, 3);
  assert.equal(compact.after.files, 1);
  assert.deepEqual((await read()).sort(), [1, 2, 3]);
  const next = await planMaintenance(target, { catalog });
  const stats = await applyMaintenance(next, { catalog, action: 'stats' });
  assert.equal(stats.changed, true);
  assert.equal(stats.before.version, stats.after.version);
  await assert.rejects(applyMaintenance(next, { catalog, action: 'stats' }), StalePlanError);
  const cluster = await planMaintenance(target, { catalog, clusterBy: ['id'] });
  await applyMaintenance(cluster, { catalog, action: 'cluster' });
  assert.deepEqual(await read(), [1, 2, 3]);
});

test('REST detects intervening commits both before and during a rewrite', async (t) => {
  const { catalog, target, identifier, read } = await setup(t);
  const first = await planMaintenance(target, { catalog, minFiles: 2 });
  await (await catalog.loadTable(identifier)).append([{ id: 4 }]);
  await assert.rejects(applyMaintenance(first, { catalog, action: 'compact' }), StalePlanError);
  const plan = await planMaintenance(target, { catalog, minFiles: 2 });
  const commit = catalog.commitTable.bind(catalog);
  let raced = false;
  catalog.commitTable = async (change, options) => {
    if (!raced) {
      raced = true;
      await (await catalog.loadTable(identifier)).append([{ id: 5 }]);
    }
    return commit(change, options);
  };
  await assert.rejects(applyMaintenance(plan, { catalog, action: 'compact' }));
  assert.equal(raced, true);
  assert.deepEqual((await read()).sort(), [1, 2, 3, 4, 5]);
  assert.equal((await planMaintenance(target, { catalog })).before.files, 5);
});

test('REST expiration checks the reviewed metadata pointer and preserves a concurrent tag', async (t) => {
  const { catalog, target, identifier } = await setup(t);
  const now = Date.now();
  t.mock.method(Date, 'now', () => now + 10 * 86_400_000);
  const plan = await planMaintenance(target, { catalog, cleanup: true });
  const expire = plan.actions.find((a) => a.kind === 'expire');
  assert.equal(expire.snapshotIds.length, 1);
  const commit = catalog.commitTable.bind(catalog);
  let raced = false;
  catalog.commitTable = async (change, options) => {
    if (!raced) {
      raced = true;
      assert.equal(change.expectedMetadataLocation, plan.before.revision);
      await commit({
        identifier,
        requirements: [{ type: 'assert-table-uuid', uuid: plan.before.id }],
        updates: [
          {
            action: 'set-snapshot-ref',
            'ref-name': 'audit',
            type: 'tag',
            'snapshot-id': BigInt(expire.snapshotIds[0]),
          },
        ],
      });
    }
    return commit(change, options);
  };
  await assert.rejects(applyMaintenance(plan, { catalog, action: 'expire', allowCleanup: true }));
  assert.equal(raced, true);
  const fresh = await planMaintenance(target, { catalog, cleanup: true });
  assert.equal(
    fresh.actions.some((a) => a.kind === 'expire'),
    false,
  );
  assert.equal((await catalog.loadTable(identifier)).metadata.snapshots.length, 3);
});

test('REST expiration removes precisely the reviewed historical snapshots', async (t) => {
  const { catalog, target, identifier, read } = await setup(t);
  const now = Date.now();
  t.mock.method(Date, 'now', () => now + 10 * 86_400_000);
  const plan = await planMaintenance(target, { catalog, cleanup: true });
  const result = await applyMaintenance(plan, { catalog, action: 'expire', allowCleanup: true });
  assert.equal(result.changed, true);
  assert.equal((await catalog.loadTable(identifier)).metadata.snapshots.length, 2);
  assert.deepEqual((await read()).sort(), [1, 2, 3]);
});

test('CLI plans and applies with an explicit catalog endpoint on each call', async (t) => {
  const { url, token, root } = await setup(t);
  const run = async (...args) =>
    (
      await promisify(execFile)(
        process.execPath,
        ['dist/cli.js', 'pilot', ...args, '--catalog', url, '--allow-local-files'],
        {
          env: { ...process.env, ICEBERG_BEARER_TOKEN: token },
        },
      )
    ).stdout;
  const file = join(root, 'review.json');
  const preview = await run('plan', 'iceberg', 'retail.orders', '--min-files', '2');
  assert.equal(preview.includes(token), false);
  await writeFile(file, preview);
  assert.equal(JSON.parse(await run('apply', file, '--action', 'compact')).after.files, 1);
});

test('partition pages yield one independently applicable preview per pinned table', async (t) => {
  const { catalog, identifier, read } = await setup(t);
  const table = await catalog.loadTable(identifier);
  const snapshotId = String(table.currentSnapshot()['snapshot-id']);
  const other = { namespace: identifier.namespace, name: 'empty' };
  await catalog.createTable(other, defineSchema([required('id', 'int')]));
  const pages = [
    { identifier: structuredClone(identifier), snapshotId, rows: [], nextOffset: 3 },
    { identifier: other, snapshotId: null },
    { identifier: structuredClone(identifier), snapshotId },
  ];
  let opens = 0;
  const open = catalog.openTable.bind(catalog);
  catalog.openTable = async (...args) => {
    opens++;
    return open(...args);
  };
  const preview = planSnapshotMaintenance(pages, { catalog, minFiles: 2, concurrency: 2 });
  pages[0].identifier.namespace = ['changed'];
  const plans = await preview;
  assert.equal(opens, 2);
  assert.deepEqual(
    plans.map((p) => p.before.version),
    [snapshotId, 'empty'],
  );
  assert.deepEqual(
    plans.map((p) => p.before.files),
    [3, 0],
  );
  assert.equal(plans[0].actions[0].kind, 'compact');
  assert.deepEqual(plans[0].target.identifier.namespace, ['retail']);
  assert.equal(plans[1].actions.length, 0);
  const saved = JSON.parse(JSON.stringify(plans[0]));
  const compacted = await applyMaintenance(saved, { catalog, action: 'compact' });
  assert.equal(compacted.after.files, 1);
  assert.deepEqual((await read()).sort(), [1, 2, 3]);
  await assert.rejects(planSnapshotMaintenance([pages[2]], { catalog }), StalePlanError);
  await assert.rejects(
    planSnapshotMaintenance([{ identifier, snapshotId: null }], { catalog }),
    StalePlanError,
  );
});

test('validates signed snapshot IDs and conflicting pages before reading the catalog', async () => {
  const catalog = {
    openTable() {
      assert.fail('opened a table during preflight');
    },
  };
  const identifier = { namespace: ['a.b'], name: 'c' };
  const page = { identifier, snapshotId: '9007199254740993' };
  for (const snapshotId of [
    1,
    1n,
    '',
    '00',
    '01',
    '-0',
    '+2',
    '-9223372036854775809',
    '9223372036854775808',
    undefined,
  ]) {
    await assert.rejects(planSnapshotMaintenance([{ identifier, snapshotId }], { catalog }), /snapshotId/);
  }
  for (const snapshotId of [null, '9007199254740992', '-9223372036854775808', '9223372036854775807']) {
    await assert.rejects(
      planSnapshotMaintenance([page, { identifier, snapshotId }], { catalog }),
      StalePlanError,
    );
  }
  assert.deepEqual(await planSnapshotMaintenance([], { catalog }), []);
  await assert.rejects(planSnapshotMaintenance([page], { catalog, concurrency: 0 }), /concurrency/);
});

test('keeps literal dots distinct and bounds the number of active table previews', async () => {
  const inputs = [['a.b'], ['a', 'b'], ['a'], ['b'], ['c']].map((namespace) => ({
    identifier: { namespace, name: 'visits' },
    snapshotId: null,
  }));
  let active = 0,
    peak = 0;
  const catalog = {
    async openTable({ namespace }) {
      peak = Math.max(++active, peak);
      await new Promise((resolve) => setImmediate(resolve));
      active--;
      return {
        currentSnapshot: () => undefined,
        planFiles: async () => [],
        uuid: () => JSON.stringify(namespace),
        metadataLocation: 'version',
        metadata: {},
      };
    },
  };
  const plans = await planSnapshotMaintenance(inputs, { catalog, concurrency: 2 });
  assert.equal(peak, 2);
  assert.deepEqual(
    plans.map((p) => p.target.identifier),
    inputs.map((s) => s.identifier),
  );
});

test('a moved head stops planning before any manifest or data read', async () => {
  let reads = 0;
  const catalog = {
    async openTable() {
      return {
        currentSnapshot: () => ({ 'snapshot-id': 9007199254740993n }),
        planFiles: async () => {
          reads++;
          return [];
        },
        uuid: () => 'retail',
      };
    },
  };
  const page = { identifier: { namespace: ['retail'], name: 'orders' }, snapshotId: '9007199254740992' };
  await assert.rejects(planSnapshotMaintenance([page], { catalog }), StalePlanError);
  assert.equal(reads, 0);
});
