import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { fileURLToPath } from 'node:url';
import { writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { createTable, openTable, s } from 'delta-typescript';
import { encodeJson, decodeJson } from '../../dist/branch/cli-json.js';
import { fixture, a, b } from './fixtures.mjs';
const command = fileURLToPath(new URL('../../dist/cli.js', import.meta.url));
const exec = promisify(execFile);

test('CLI preview prints both versions of a conflicting row and keeps main intact', async (t) => {
  const { lake, work, sources, delta, mainDelta } = await fixture(t);
  const branch = await lake.create('audit', { orders: sources.orders });
  await branch.overwrite('orders', [{ ...a, region: 'branch' }]);
  const main = { ...a, region: 'main' };
  await (await openTable(delta)).overwrite([main]);
  const preview = (...args) =>
    exec(process.execPath, [command, 'branch', 'preview', 'audit', 'orders', '--workspace', work, ...args]);
  await assert.rejects(preview(), { code: 1, stderr: /--keys/ });
  await assert.rejects(preview('--keys', 'id'), (error) => {
    assert.equal(error.code, 2);
    const result = JSON.parse(error.stdout);
    assert.equal(result.conflicts.length, 1);
    const [conflict] = result.conflicts;
    assert.deepEqual(conflict.key, { id: { $bigint: String(a.id) } });
    assert.equal(conflict.base.region, a.region);
    assert.equal(conflict.staged.region, 'branch');
    assert.equal(conflict.current.region, 'main');
    return true;
  });
  assert.deepEqual(await mainDelta(), [main]);
  await branch.drop();
});

test('a CLI preview can be read back with binary keys and nested maps intact', async (t) => {
  const { lake, work, folder } = await fixture(t);
  const path = join(folder, 'metrics');
  const schema = s.struct({ id: s.binary(), metrics: s.map(s.long(), s.double()) });
  await createTable(path, schema);
  const branch = await lake.create('audit', { metrics: { format: 'delta', path } });
  const rows = [{ id: { $bytes: 'AP8=' }, metrics: { $map: [[{ $bigint: String(a.id) }, 0.125]] } }];
  const file = join(folder, 'rows.json');
  await writeFile(file, JSON.stringify(rows));
  const run = async (...args) =>
    JSON.parse((await exec(process.execPath, [command, 'branch', ...args, '--workspace', work])).stdout);
  await run('append', 'audit', 'metrics', file);
  assert.deepEqual((await run('preview', 'audit', 'metrics', '--keys', 'id')).rows, rows);
  assert.deepEqual(await run('read', 'audit', 'metrics'), rows);
  await branch.drop();
});

test('CLI JSON preserves non-finite numbers, dates and literal tag-shaped records', () => {
  const data = [
    Infinity,
    -Infinity,
    NaN,
    -0,
    1e30,
    1.25,
    new Date(0),
    4n,
    { $bytes: 'literal' },
    { $record: ['name', 'value'] },
    { $bigint: '5' },
    new Map([[2n, new Uint8Array([0, 1])]]),
  ];
  assert.deepEqual(decodeJson(encodeJson(data)), data);
  for (const invalid of [
    '{"$bytes":"@"}',
    '{"$map":[[1,2],[1,3]]}',
    '{"$map":[[1]]}',
    '{"$date":"?"}',
    '{"$number":"12x"}',
    '{"$bigint":""}',
    '9007199254740993',
    '1e999',
  ]) {
    assert.throws(() => decodeJson(invalid));
  }
});

test('CLI accepts exact integers and checks the reviewed revision before merge', async (t) => {
  const { work, sources, folder, mainDelta } = await fixture(t);
  const run = async (...args) =>
    (await exec(process.execPath, [command, 'branch', ...args, '--workspace', work], { timeout: 60000 }))
      .stdout;
  assert.match(await run('merge', '--help'), /--revision/);
  assert.match(await run('--version'), /^\d+\.\d+\.\d+/);
  await assert.rejects(run('--invalid-cli-option'), { code: 1 });
  const spec = join(folder, 'tables.json'),
    rows = join(folder, 'rows.json');
  await writeFile(spec, JSON.stringify({ orders: sources.orders }));
  await writeFile(rows, JSON.stringify([{ id: { $bigint: '2' }, region: 'west' }]));
  const before = JSON.parse(await run('create', 'review', spec));
  await run('append', 'review', 'orders', rows);
  assert.deepEqual(JSON.parse(await run('read', 'review', 'orders', '--base')), [
    { id: { $bigint: String(a.id) }, region: a.region },
  ]);
  assert.deepEqual(JSON.parse(await run('diff', 'review', 'orders', '--keys', 'id')), [
    { type: 'insert', after: { id: { $bigint: '2' }, region: 'west' } },
  ]);
  await assert.rejects(run('merge', 'review', '--revision', before.revision), { code: 1 });
  const check = JSON.parse(await run('check', 'review'));
  assert.equal(check.ok, true);
  assert.equal(JSON.parse(await run('merge', 'review', '--revision', check.revision)).status, 'merged');
  assert.deepEqual(await mainDelta(), [a, b]);
  await run('drop', 'review');
  assert.deepEqual(JSON.parse(await run('list')), []);
});

test('CLI rebase requires the original revision and returns the new review for approval', async (t) => {
  const { lake, work, folder, sources, delta, mainDelta } = await fixture(t);
  const original = await lake.create('audit', { orders: sources.orders });
  await original.append('orders', [b]);
  const { revision } = await original.check();
  const extra = { id: a.id - 1n, region: 'new' };
  await (await openTable(delta)).append([extra]);
  const file = join(folder, 'keys.json');
  await writeFile(file, JSON.stringify({ orders: ['id'] }));
  const run = (...args) =>
    exec(process.execPath, [
      command,
      'branch',
      'rebase',
      'audit',
      'second',
      file,
      '--workspace',
      work,
      ...args,
    ]);
  await assert.rejects(run(), { code: 1, stderr: /--revision/ });
  const review = decodeJson((await run('--revision', revision)).stdout);
  assert.notEqual(review.revision, revision);
  const fresh = lake.open('second');
  assert.deepEqual(await fresh.check(), review);
  assert.deepEqual(new Set(await fresh.read('orders')), new Set([a, b, extra]));
  assert.deepEqual(await mainDelta(), [a, extra]);
  await fresh.drop();
  await original.drop();
});
