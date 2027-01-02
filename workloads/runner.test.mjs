import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { markdown, median, summarize } from './report.mjs';
import { execute, options, schedule } from './runner.mjs';

test('the matrix runs each combination exactly once per repetition', () => {
  const config = options(['replay', 'vision', 'replay', '--benchmark', '--sizes=32,257,32']);
  const jobs = [...schedule(config)];
  assert.equal(jobs.length, 12);
  assert.equal(new Set(jobs.map((job) => JSON.stringify(job))).size, 12);
  assert.deepEqual(jobs[0], { name: 'replay', size: 32, sample: 1 });
  assert.deepEqual(jobs[4], { name: 'vision', size: 257, sample: 2 });
});

test('input errors are rejected before any builds', () => {
  for (const arg of [
    'toString',
    '../test',
    '--samples=0',
    '--sizes=31',
    '--sizes=32,',
    '--sizes=1e5',
    '--timeout-ms=2147483648',
    '--unknown',
  ]) {
    assert.throws(() => options([arg]), undefined, arg);
  }
});

test('rates use actual units and the median time, with failures kept separate', () => {
  const good = (ms) => ({ ok: true, units: 36, elapsedMs: ms, peakMiB: ms, stages: { read: ms / 2 } });
  assert.equal(median([3, 1, 4, 2]), 2.5);
  const s = summarize([good(20), good(100), good(10)]);
  assert.equal(s.elapsedMs, 20);
  assert.equal(s.rate, 1800);
  assert.equal(s.peakMiB, 100);
  assert.deepEqual(s.stages, [{ stage: 'read', ms: 10 }]);
  assert.deepEqual(summarize([good(20), { ok: false }]), { passed: 1, total: 2 });
  assert.deepEqual(summarize([]), { passed: 0, total: 0 });
});

test('a failed verification or incomplete group earns no throughput', () => {
  const report = {
    config: options(['vision', '--samples=2', '--sizes=32']),
    host: {},
    packages: {},
    samples: [
      {
        name: 'vision',
        size: 32,
        ok: true,
        units: 32,
        elapsedMs: 1,
        peakMiB: 100,
        stages: { decode: 1 },
        evidence: { pixels: 32 },
      },
    ],
  };
  assert.match(markdown(report), /1\/2 \| - \| -/);
  report.samples.push({ name: 'vision', size: 32, sample: 2, ok: false, phase: 'verify', error: 'pixel 7' });
  const text = markdown(report);
  assert.match(text, /1\/2 \| - \| -/);
  assert.match(text, /sample 2 · verify/);
  assert.match(text, /pixel 7/);
});

async function fixture(t, source, timeout = 10000) {
  const dir = await mkdtemp(join(tmpdir(), 'pipeline-test-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const file = join(dir, 'job.mjs');
  await writeFile(file, source);
  return execute(file, 32, dir, timeout);
}

test('the worker transports only checked evidence even with a noisy library', async (t) => {
  const result = await fixture(
    t,
    `
    console.log("library starting");
    export const prepare = size => ({
      units: 36,
      run: ({ stage }) => stage("read", () => BigInt(size)),
      verify: value => ({ value: String(value) }),
    });
  `,
  );
  assert.equal(result.ok, true);
  assert.equal(result.units, 36);
  assert.deepEqual(result.evidence, { value: '32' });
  assert.ok(result.elapsedMs >= result.stages.read);
  assert.ok(result.peakMiB > 0);
});

test('corruption, stage errors, early exits and stalls remain failures', async (t) => {
  const corrupt = await fixture(
    t,
    `
    import assert from "node:assert/strict";
    export const prepare = size => ({
      run: () => size - 1,
      verify: rows => assert.equal(rows, size),
    });
  `,
  );
  assert.equal(corrupt.phase, 'verify');
  assert.equal(corrupt.ok, false);
  assert.equal(corrupt.elapsedMs, undefined);
  const broken = await fixture(
    t,
    `
    export const prepare = () => ({
      run: ({stage}) => stage("copy", () => { throw new Error("malformed record"); }),
    });
  `,
  );
  assert.equal(broken.phase, 'copy');
  assert.match(broken.error, /malformed record/);
  assert.equal((await fixture(t, 'process.exit(0)')).phase, 'worker');
  assert.equal((await fixture(t, 'for (;;) {}', 200)).phase, 'timeout');
});
