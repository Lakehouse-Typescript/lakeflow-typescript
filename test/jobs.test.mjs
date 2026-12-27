import assert from 'node:assert/strict';
import { test } from 'node:test';
import { setImmediate } from 'node:timers/promises';
import { runJob } from 'lakeflow-typescript';

test('bounded concurrency, retry, task dependencies and outputs', async () => {
  let active = 0,
    maximum = 0;
  const independent = ['a', 'b', 'c'].map((name) => ({
    name,
    async run() {
      maximum = Math.max(maximum, ++active);
      await setImmediate();
      active--;
      return name;
    },
  }));
  const job = await runJob(
    [
      {
        name: 'join',
        dependsOn: ['a', 'b', 'c'],
        retries: 1,
        retryDelayMs: 1,
        run({ attempt, upstream }) {
          if (attempt === 1) throw new Error('retry me');
          return [...upstream.values()].map((t) => t.output).join('');
        },
      },
      ...independent,
    ],
    { concurrency: 2 },
  );
  assert.equal(maximum, 2);
  assert.equal(job.status, 'succeeded');
  assert.deepEqual(job.tasks.get('join'), { attempts: 2, status: 'succeeded', output: 'abc' });
});

test('a deep reverse-declared chain runs each task exactly once', async () => {
  const length = 10000;
  let calls = 0;
  const chain = Array.from({ length }, (_, i) => ({
    name: String(i),
    dependsOn: i + 1 < length ? [String(i + 1)] : [],
    run({ upstream }) {
      calls++;
      return (upstream.get(String(i + 1))?.output ?? 0) + 1;
    },
  }));
  const result = await runJob(chain);
  assert.equal(calls, length);
  assert.equal(result.tasks.get('0').output, length);
});

test('a shared dependency wakes all branches and starts the join once', async () => {
  const calls = [];
  const job = await runJob(
    [
      { name: 'join', dependsOn: ['first', 'second', 'first'], run: ({ upstream }) => [...upstream.keys()] },
      ...['first', 'second'].map((name) => ({ name, dependsOn: ['source'], run: () => calls.push(name) })),
      { name: 'source', run: () => calls.push('source') },
    ],
    { concurrency: 1 },
  );
  assert.deepEqual(calls, ['source', 'first', 'second']);
  assert.deepEqual(job.tasks.get('join').output, ['first', 'second']);
});

test('failure handlers, cleanup and independent branches still run', async () => {
  const ran = [];
  const job = await runJob([
    {
      name: 'first',
      retries: 2,
      run() {
        throw new Error('permanent');
      },
    },
    { name: 'blocked', dependsOn: ['first'], run: () => ran.push('blocked') },
    { name: 'notify', dependsOn: ['first'], runIf: 'anyFailed', run: () => ran.push('notify') },
    { name: 'cleanup', dependsOn: ['blocked', 'notify'], runIf: 'allDone', run: () => ran.push('cleanup') },
    { name: 'independent', run: () => ran.push('independent') },
  ]);
  assert.equal(job.status, 'failed');
  assert.equal(job.tasks.get('first').attempts, 3);
  assert.equal(job.tasks.get('blocked').status, 'skipped');
  assert.deepEqual(ran, ['independent', 'notify', 'cleanup']);
});

test('validates the full job graph before executing tasks', async () => {
  let called = false;
  const a = {
    name: 'a',
    run() {
      called = true;
    },
  };
  await assert.rejects(runJob([a, { ...a, name: 'b', dependsOn: ['c'] }]), /Unknown/);
  await assert.rejects(runJob([a, { ...a, name: 'b', dependsOn: ['b'] }]), /cycle/);
  await assert.rejects(runJob([a, a]), /Duplicate/);
  await assert.rejects(runJob([a], { concurrency: 0 }), /concurrency/);
  await assert.rejects(runJob([{ ...a, retries: -1 }]), /retry/);
  assert.equal(called, false);
});
