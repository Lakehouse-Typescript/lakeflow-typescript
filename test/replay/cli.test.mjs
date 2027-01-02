import assert from 'node:assert/strict';
import test from 'node:test';
import { spawnSync } from 'node:child_process';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { mkdtemp, rm, writeFile, readFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { parsePlan, serializePlan, checkHistory } from 'lakeflow/replay';

const path = (name) => fileURLToPath(new URL('../../' + name, import.meta.url));
const run = (...args) =>
  spawnSync(process.execPath, [path('dist/cli.js'), 'replay', ...args], { encoding: 'utf8', timeout: 10000 });
const source = path('examples/replay/events.ndjson');
const keys = ['--key', 'tenant,id', '--deleted', 'deleted'];

test('the CLI reproduces and runs a saved v1 schedule byte for byte', async () => {
  const fixture = path('test/replay/fixtures/plan-v1.json');
  const original = await readFile(fixture, 'utf8');
  const plan = parsePlan(original);
  assert.equal(serializePlan(plan), original.trim());
  assert.equal(plan.events[1].id, 9007199254740993n);
  const generated = run('plan', source, '--seed', '31');
  assert.equal(generated.status, 0, generated.stderr);
  assert.equal(generated.stdout, original);
  const replay = run('run', fixture, ...keys, '--adapter', path('examples/replay/adapter.mjs'));
  assert.equal(replay.status, 0, replay.stderr);
  assert.equal(JSON.parse(replay.stdout).ok, true);
});

test('save a plan, run a local adapter and verify persisted history', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'replay-cli-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const planPath = join(dir, 'plan.json'),
    history = join(dir, 'history.ndjson');
  const plan = run(
    'plan',
    source,
    '--seed',
    '17',
    '--window',
    '6',
    '--duplicate',
    '0.5',
    '--restart',
    '0.5',
    '--lost-ack',
    '0.6',
  );
  assert.equal(plan.status, 0, plan.stderr);
  await writeFile(planPath, plan.stdout);
  const restored = parsePlan(plan.stdout);
  assert.equal(restored.events[1].id, 9007199254740993n);
  const args = [
    'run',
    planPath,
    ...keys,
    '--adapter',
    path('examples/replay/adapter.mjs'),
    '--history',
    history,
  ];
  const result = run(...args);
  assert.equal(result.status, 0, result.stderr);
  assert.equal(JSON.parse(result.stdout).writes, 14);
  const text = await readFile(history, 'utf8');
  assert(
    checkHistory(
      restored,
      text
        .trim()
        .split('\n')
        .map((line) => JSON.parse(line)),
    ).ok,
  );
  assert.equal(run(...args).status, 2);
  assert.equal(await readFile(history, 'utf8'), text);
});

test('the CLI distinguishes clean snapshots, stale data and input errors', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'replay-check-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const actual = join(dir, 'actual.json');
  const original = (await readFile(source, 'utf8')).trim().split('\n');
  await writeFile(actual, '[' + original[1] + ',' + original[2] + ']');
  const args = ['check', source, actual, ...keys];
  assert.equal(run(...args).status, 0);
  await writeFile(actual, '[' + original[1] + ',' + original[3] + ']');
  const result = run(...args);
  assert.equal(result.status, 1, result.stderr);
  const issue = JSON.parse(result.stdout).issues[0];
  assert.equal(issue.kind, 'stale');
  assert.equal(issue.actual.id, '9007199254740992');
  await writeFile(actual, '[{}]');
  assert.equal(run(...args).status, 2);
  assert.equal(run('plan', source, '--key', 'id').status, 2);
  assert.equal(run('plan', source, '--seed', '-2').status, 2);
  assert.equal(run('--help').status, 0);
});
