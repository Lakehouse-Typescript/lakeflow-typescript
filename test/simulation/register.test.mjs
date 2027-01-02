import test from 'node:test';
import assert from 'node:assert/strict';
import { Simulation, simulateCheckpoints, simulateDelivery, stressCheckpoints } from 'lakeflow/simulation';
import { checkRegister, checkDeliveries, minimize } from 'lakeflow/verification';
import { MemoryStore } from 'lakeflow/checkpoints';
import { FoundationDBStore } from 'lakeflow/coordination';
import { spawnSync } from 'node:child_process';
import { join } from 'node:path';
import { readFile, writeFile } from 'node:fs/promises';
import { temporary } from '../temp.mjs';

const write = { id: 'a', worker: 'A', kind: 'write', start: 0, end: 2, value: '1', outcome: 'ok' };
const read = { id: 'b', worker: 'B', kind: 'read', start: 3, end: 4, value: null, outcome: 'ok' };
test('register checker distinguishes overlapping, impossible, unknown and bounded histories', () => {
  assert.equal(checkRegister([write, read]).verdict, 'invalid');
  assert.deepEqual(checkRegister([write, { ...read, start: 1 }]).order, ['b', 'a']);
  assert.equal(checkRegister([write, { ...read, value: '1' }], { maxStates: 1 }).verdict, 'inconclusive');
  assert.equal(checkRegister([{ ...write, outcome: 'unknown' }, read]).verdict, 'valid');
  assert.equal(
    checkRegister([
      { ...write, outcome: 'unknown' },
      read,
      { ...read, id: 'c', start: 5, end: 6, value: '1' },
    ]).verdict,
    'valid',
  );
  assert.equal(
    checkRegister([
      { ...write, outcome: 'failed' },
      { ...read, value: '1' },
    ]).verdict,
    'invalid',
  );
  const cas = { ...write, kind: 'cas', expected: null, applied: true };
  assert.equal(checkRegister([cas, { ...cas, id: 'c' }]).verdict, 'invalid');
  assert.equal(checkRegister([cas, { ...cas, id: 'c', applied: false }]).verdict, 'valid');
  assert.throws(() => checkRegister([write, write]), /Invalid/);
  assert.throws(() => checkRegister([{ ...write, end: -1 }]), /Invalid/);
  assert.throws(() => checkRegister([{ ...cas, applied: undefined }]), /Invalid/);
});
test('partial receipts, fencing, duplicate effects and premature acknowledgements', () => {
  const claim = { kind: 'claim', epoch: 1n };
  const first = { kind: 'effect', epoch: 1n, sink: 'a', from: 0n, to: 100n, token: 'one' };
  const second = { ...first, sink: 'b', epoch: 2n };
  const ack = { kind: 'ack', epoch: 2n, to: 100n };
  const check = (...events) => checkDeliveries([claim, first, ...events], ['a', 'b']);
  const takeover = { ...claim, epoch: 2n };
  assert.equal(check(takeover, second, ack).ok, true);
  assert.equal(check(takeover, ack).reason, 'unconfirmed source acknowledgement');
  assert.equal(check(takeover, first).reason, 'stale writer');
  assert.equal(check(first).reason, 'duplicate effect');
});
test('a seed reproduces the complete simulation including partitions, crashes, disk full and lost replies', async () => {
  const outcomes = new Set();
  for (let seed = 1; seed < 25; seed++) {
    const run = await simulateCheckpoints({ seed });
    assert.deepEqual(run, await simulateCheckpoints({ seed }));
    assert.equal(run.verdict, 'valid');
    for (const entry of run.trace) {
      outcomes.add(entry.outcome);
    }
  }
  assert.deepEqual([...outcomes].sort(), ['crashed', 'disk-full', 'executed', 'lost-reply', 'partitioned']);
  const clock = new Simulation();
  clock.schedule(0, 'first', () => clock.schedule(0, 'second', () => {}));
  await assert.rejects(clock.run(1), /budget/);
  await assert.rejects(simulateCheckpoints({ workers: 0 }), /worker rounds/);
  assert.throws(() => new Simulation(-1), /seed/);
});
test('simulator catches a store acknowledging writes without storing them', async () => {
  class Broken extends MemoryStore {
    compareAndSwap() {
      return true;
    }
  }
  const run = await simulateCheckpoints({ store: new Broken() });
  assert.equal(run.verdict, 'invalid');
  const reduced = await minimize(['read', 'pause', 'irrelevant', 'takeover', 'write'], (s) =>
    ['pause', 'takeover', 'write'].every((x) => s.includes(x)),
  );
  assert.deepEqual(reduced, ['pause', 'takeover', 'write']);
});
test('concurrent SQLite worker histories are independently checkable', async () => {
  const run = await stressCheckpoints({ workers: 3, rounds: 5 });
  assert.equal(run.verdict, 'valid');
  assert.equal(run.history.length, 31);
  assert.equal(run.history.at(-1).value, String(run.history.filter((entry) => entry.applied).length));
});
test('CLI round-trips the generated trace and reports invalid histories with a failing exit code', async (t) => {
  const file = join(temporary(t), 'trace.json');
  function run(...args) {
    return spawnSync(process.execPath, ['dist/cli.js', ...args], { encoding: 'utf8' });
  }
  assert.equal(run('simulate', '--seed', '5', '--seeds', '3', '--out', file).status, 0);
  assert.equal(run('verify-history', file).status, 0);
  assert.equal(run('simulate', '--out', file).status, 1);
  await writeFile(file, JSON.stringify([write, read]));
  const failed = run('verify-history', file);
  assert.equal(failed.status, 1);
  assert.equal(JSON.parse(failed.stdout).verdict, 'invalid');
});
test('ambiguous transaction outcomes propagate for receipt inspection', async () => {
  const store = new FoundationDBStore({
    async transact(fn, options) {
      assert.equal(options.retryUnknownResult, false);
      await fn({ get: async () => undefined, set: () => {} });
      throw new Error('unknown commit');
    },
  });
  await assert.rejects(store.compareAndSwap('k', undefined, 'data'), /unknown commit/);
});

test('actual writer takeover and lost sink replies preserve exactly one effect per token', async () => {
  const run = await simulateDelivery({ seed: 41, rounds: 30 });
  assert.deepEqual(run, await simulateDelivery({ seed: 41, rounds: 30 }));
  assert.equal(run.ok, true);
  assert.equal(run.offset, 30n);
  assert.equal(run.history.filter((entry) => entry.kind === 'effect').length, 60);
  assert.ok(run.trace.some((e) => e.label.startsWith('takeover')));
  assert.ok(run.trace.some((e) => e.outcome === 'lost-reply'));
  assert.equal(checkDeliveries(run.history.slice(0, -1), run.sinks, 0n, 30n).reason, 'incomplete delivery');
  assert.throws(() => checkDeliveries([{ kind: 'claim', epoch: '1' }], ['a']), /Invalid event/);
});

test('delivery traces use exact decimal offsets and check every effect again on reload', async (t) => {
  const file = join(temporary(t), 'history.json');
  function run(...args) {
    return spawnSync(process.execPath, ['dist/cli.js', ...args], { encoding: 'utf8' });
  }
  const generated = run('simulate', '--scenario', 'delivery', '--seeds', '10', '--out', file);
  assert.equal(generated.status, 0, generated.stderr);
  const input = JSON.parse(await readFile(file, 'utf8'));
  assert.equal(input.history.at(-1).to, '4');
  assert.equal(run('verify-history', file).status, 0);
  input.history.at(-1).epoch = '1';
  await writeFile(file, JSON.stringify(input));
  const result = run('verify-history', file);
  assert.equal(result.status, 1);
  assert.equal(JSON.parse(result.stdout).reason, 'stale writer');
});
