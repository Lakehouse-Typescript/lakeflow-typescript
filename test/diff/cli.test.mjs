import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, writeFile, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { fileURLToPath } from 'node:url';
import { spawnSync } from 'node:child_process';

const cli = fileURLToPath(new URL('../../dist/cli.js', import.meta.url));
const run = (...args) =>
  spawnSync(process.execPath, [cli, 'diff', ...args], { encoding: 'utf8', timeout: 10000 });

test('JSON Lines work in every mode with large keys and UTF-8 text crossing a chunk boundary', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'lakediff-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const left = join(dir, 'left.jsonl'),
    right = join(dir, 'right.jsonl');
  const prefix = '{"id":9007199254740992,"amount":"1.00","text":"';
  const first = prefix + 'x'.repeat(65535 - prefix.length) + '🚚"}';
  const next = '{"id":9007199254740993,"amount":"2.00"}';
  const args = ['compare', left, right, '--keys', 'id', '--integer', 'id', '--decimal', 'amount:2:19'];
  await writeFile(left, first + '\r\n\r\n' + next);
  await writeFile(right, first + '\n{"id":"9007199254740993","amount":"2"}\n');
  for (const flags of [[], ['--sorted'], ['--run-rows', '1']]) {
    const result = run(...args, ...flags);
    assert.equal(result.status, 0, result.stderr);
    assert.equal(JSON.parse(result.stdout).matched, 2);
  }
  await writeFile(right, first + '\n' + next.replace('2.00', '2.01'));
  const changed = run(...args, '--sorted');
  assert.equal(changed.status, 1, changed.stderr);
  assert.equal(JSON.parse(changed.stdout).samples[0].key.id, '9007199254740993');
  assert.equal(JSON.parse(run(...args, '--limit', '0').stdout).samples.length, 0);
  await writeFile(right, first + '\n\n{');
  assert.match(run(...args).stderr, /right.jsonl:3/);
  await writeFile(right, Buffer.from([0xff]));
  assert.equal(run(...args).status, 2);
  await writeFile(right, next + '\n' + first);
  assert.equal(run(...args, '--sorted').status, 2);
  assert.equal(run(...args, '--run-rows', '1').status, 0);
  assert.equal(run(...args, '--run-rows', '0').status, 2);
  assert.equal(run(...args, '--run-rows', '1', '--sorted').status, 2);
  assert.equal(run(...args, '--integer', 'id').status, 2);
});

test('decimal JSON numbers are exact amounts in every comparison mode', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'lakediff-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const left = join(dir, 'left.jsonl'),
    right = join(dir, 'right.jsonl');
  const args = [left, right, '--keys', 'id', '--integer', 'id', '--decimal', 'amount:2:18'];
  await writeFile(
    left,
    [
      '{"id":1.0,"amount":9007199254740993}',
      '{"id":200e-2,"amount":9007199254740993.01,"detail":{"amount":1}}',
      '{"id":3,"amount":-12300e-4}',
      '{"id":4,"amount":0.001e1}',
    ].join('\n'),
  );
  const exact = [
    '{"id":1,"amount":"9007199254740993.00"}',
    '{"id":2,"amount":"9007199254740993.01","detail":{"amount":1}}',
    '{"id":3,"amount":"-1.23"}',
    '{"id":4,"amount":"0.01"}',
  ].join('\n');
  for (const flags of [[], ['--sorted'], ['--run-rows', '1']]) {
    await writeFile(right, exact);
    const same = run(...args, ...flags);
    assert.equal(same.status, 0, same.stderr);
    assert.equal(JSON.parse(same.stdout).matched, 4);
    await writeFile(
      right,
      exact
        .replace('9007199254740993.00', '90071992547409.93')
        .replace('9007199254740993.01', '9007199254740993.02')
        .replace('"amount":1}', '"amount":"1"}'),
    );
    const changed = run(...args, ...flags);
    assert.equal(changed.status, 1, changed.stderr);
    const report = JSON.parse(changed.stdout);
    assert.equal(report.changed, 2);
    assert.deepEqual(
      report.samples.map((s) => s.columns),
      [['amount'], ['amount', 'detail']],
    );
    assert.equal(report.samples[1].left.amount, '9007199254740993.01');
    assert.equal(report.samples[1].left.detail.amount, 1);
  }
});

test('exact numeric rules reject fractions lost to rounding, underflow and precision overflow', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'lakediff-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const file = join(dir, 'values.jsonl');
  for (const [token, rule, error] of [
    ['1.0000000000000001', 'integer', /exact integer/],
    ['1e-500', 'integer', /exact integer/],
    ['1.23000000000000001', 'decimal', /rounding/],
    ['9007199254740993', 'decimal', /precision/],
    ['1e999999999', 'decimal', /precision/],
  ]) {
    await writeFile(file, '{"id":' + token + '}');
    const result = run(file, file, '--keys', 'id', '--' + rule, rule === 'integer' ? 'id' : 'id:2:17');
    assert.equal(result.status, 2, token);
    assert.match(result.stderr, error);
    assert.equal(result.stdout, '');
  }
  await writeFile(file, '{"id":1,"ignored":1.1}');
  const projected = run(file, file, '--keys', 'id', '--columns', 'id', '--integer', 'ignored');
  assert.equal(projected.status, 0, projected.stderr);
});

test('compare and positional invocations return the same reports and exit codes', () => {
  const left = fileURLToPath(new URL('../../examples/diff/export.ndjson', import.meta.url));
  const right = fileURLToPath(new URL('../../examples/diff/import.ndjson', import.meta.url));
  for (const [other, expected] of [
    [left, 0],
    [right, 1],
  ]) {
    const args = [left, other, '--keys', 'id', '--integer', 'id', '--decimal', 'amount:2:18'];
    const primary = run('compare', ...args);
    const positional = run(...args);
    assert.equal(primary.status, expected, primary.stderr);
    assert.equal(positional.status, expected, positional.stderr);
    assert.deepEqual(JSON.parse(primary.stdout), JSON.parse(positional.stdout));
    assert.equal(JSON.parse(primary.stdout).changed, expected);
  }
});

test('help describes the main command and missing arguments produce usage errors', () => {
  for (const args of [['--help'], ['compare', '--help'], ['compare', '-h']]) {
    const output = run(...args);
    assert.equal(output.status, 0);
    assert.match(output.stdout, /^Usage: lakeflow diff compare LEFT RIGHT --keys id/);
    assert.match(output.stdout, /lakeflow diff LEFT RIGHT --keys id/);
  }
  for (const args of [
    ['compare'],
    ['compare', 'a', '--keys', 'id'],
    ['compare', 'a', 'b'],
    ['compare', 'a', 'b', 'c', '--keys', 'id'],
    ['other', 'a', 'b', '--keys', 'id'],
  ]) {
    const output = run(...args);
    assert.equal(output.status, 2);
    assert.match(output.stderr, /Usage: lakeflow diff compare/);
  }
});
