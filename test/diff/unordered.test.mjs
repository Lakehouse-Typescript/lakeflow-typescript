import test from 'node:test';
import assert from 'node:assert/strict';
import { appendFile, mkdtemp, readdir, readFile, rm, truncate } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { diffRows, diffSorted, diffUnordered } from '../../dist/diff/index.js';

async function scratch(t) {
  const path = await mkdtemp(join(tmpdir(), 'diff-runs-'));
  t.after(() => rm(path, { recursive: true, force: true }));
  return path;
}

async function firstRun(directory) {
  const [work] = await readdir(directory);
  const [file] = await readdir(join(directory, work));
  return join(directory, work, file);
}

test('a missing or extra whole spill page cannot turn different tables into a match', async (t) => {
  const temporaryDirectory = await scratch(t);
  const options = { keys: ['id'], runRows: 2, temporaryDirectory };
  const rows = [{ id: 1 }, { id: 2 }, { id: 3 }];
  for (const drop of [true, false]) {
    async function* left() {
      yield* rows;
      // The third row spills the first two, one row per page.
      const file = await firstRun(temporaryDirectory);
      const bytes = await readFile(file);
      const boundary = 4 + bytes.readUInt32LE(0);
      if (drop) {
        await truncate(file, boundary);
      } else {
        await appendFile(file, bytes.subarray(boundary));
      }
    }
    const right = drop ? [rows[0], rows[2]] : [...rows, rows[1]];
    const error = drop ? /Incomplete sort run/ : /Invalid sort page length/;
    await assert.rejects(diffUnordered(left(), right, options), error);
    assert.deepEqual(await readdir(temporaryDirectory), []);
  }
});

test('an empty run stops compaction and closes the source before reading the rest', async (t) => {
  const temporaryDirectory = await scratch(t);
  let closed = false,
    consumed = 0;
  async function* left() {
    try {
      for (let id = 0; id < 64; id++) {
        consumed++;
        yield { id };
        if (id === 1) {
          await truncate(await firstRun(temporaryDirectory), 0);
        }
      }
    } finally {
      closed = true;
    }
  }
  const options = { keys: ['id'], runRows: 1, temporaryDirectory, maxSamples: 0 };
  await assert.rejects(diffUnordered(left(), [], options), /Incomplete sort run/);
  assert.ok(closed);
  assert.ok(consumed < 64);
  assert.deepEqual(await readdir(temporaryDirectory), []);
});

test('multi-pass runs preserve key order, multiplicity, original samples and exact values', async (t) => {
  const temporaryDirectory = await scratch(t);
  const keys = [
    null,
    -17,
    0.25,
    true,
    false,
    2n ** 72n,
    -3n,
    'x\0',
    '😀',
    '\uE000',
    '\uD800',
    '\uFFFD',
    new Date(-2),
    new Uint8Array([1, 0, 3]),
    { nested: [1n, null] },
    new Map([[1n, 'k']]),
  ];
  const rows = Array.from({ length: 289 }, (_, i) => ({
    tenant: keys[i % keys.length],
    id: String(i % 3),
    value: new Map([['detail', { items: [i].concat(Array(1), [undefined]), bytes: new Uint8Array([i]) }]]),
    price: i % 2 ? '-2.120' : '1.50',
  }));
  const other = rows
    .filter((_, i) => i % 5)
    .map((row, i) => ({
      ...row,
      id: BigInt(row.id),
      price: i % 4 ? row.price : 150n,
    }))
    .reverse();
  other.push({ ...other[1], tenant: 'other' });
  const options = {
    keys: ['tenant', 'id'],
    schema: { id: 'integer', price: { kind: 'decimal', scale: 2 } },
    temporaryDirectory,
    maxSamples: 500,
  };
  for (const [runRows, nulls] of [
    [1, 'last'],
    [17, 'first'],
    [1024, 'first'],
  ]) {
    const config = { ...options, runRows, nulls };
    const actual = await diffUnordered(rows, other, config);
    assert.deepEqual(actual, diffRows(rows, other, config));
    assert.deepEqual(await readdir(temporaryDirectory), []);
  }
});

test('equal projected payloads leave the same original sample after cancellation of matching copies', async () => {
  const a = Array.from({ length: 290 }, (_, i) => ({ id: '1', label: 'x', source: i }));
  const b = Array.from({ length: 287 }, () => ({ id: 1n, label: 'x' }));
  const config = { keys: ['id'], columns: ['label'], schema: { id: 'integer' }, runRows: 2 };
  const result = await diffUnordered(a, b, config);
  assert.deepEqual(result, diffRows(a, b, config));
  assert.deepEqual(
    result.samples.map((s) => s.left.source),
    [287, 288, 289],
  );
});

test('spilling snapshots reused buffers and skips unused values in count-only reports', async () => {
  async function* source() {
    const row = { id: 3, b: new Uint8Array([0, 0, 0]).subarray(1, 2) };
    for (let i = 3; i > 0; i--) {
      row.id = i;
      row.b[0] = i;
      yield row;
    }
    row.b.fill(9);
  }
  const options = { keys: ['id'], runRows: 1 };
  const diff = await diffUnordered(source(), [], options);
  assert.deepEqual(
    diff.samples.map((s) => s.left.b[0]),
    [1, 2, 3],
  );
  assert.deepEqual(
    diff.samples.map((s) => s.key.id),
    [1, 2, 3],
  );
  const countOnly = [
    { id: 1, unused: () => 1 },
    { id: 2, unused: Symbol() },
  ];
  const result = await diffUnordered(countOnly, countOnly, { ...options, columns: ['id'], maxSamples: 0 });
  assert.equal(result.matched, 2);
});

test('binary samples release spill pages and preserve aliases within a row', async () => {
  const rows = Array.from({ length: 33 }, (_, i) => {
    const id = Uint8Array.of(i);
    const bytes = Uint8Array.of(i, 0);
    return { id, bytes, detail: new Map([[id, [bytes]]]), note: i === 1 ? 'x'.repeat(1_000_000) : '' };
  });
  const right = [{ ...rows[0], note: 'changed' }, rows[1], { ...rows[2], id: Uint8Array.of(33) }];
  const report = await diffUnordered(rows, right, {
    keys: ['id'],
    columns: ['note'],
    runRows: 32,
    maxSamples: 34,
  });
  assert.equal(report.changed, 1);
  assert.equal(report.matched, 1);
  assert.equal(report.leftOnly, 31);
  assert.equal(report.rightOnly, 1);
  assert.equal(report.samples.length, 33);
  for (const sample of report.samples) {
    assert.equal(sample.key.id, (sample.left ?? sample.right).id);
    for (const row of [sample.left, sample.right]) {
      if (!row) {
        continue;
      }
      assert.equal(row.id.buffer.byteLength, 1);
      assert.equal(row.bytes.buffer.byteLength, 2);
      assert.equal(row.detail.values().next().value[0], row.bytes);
    }
  }
});

test('typed floats keep nested NaN, infinities and signed zeros distinct in keys and payloads', async () => {
  const values = [-Infinity, -1e300, -0, 0, Number.MIN_VALUE, 1e300, Infinity, NaN];
  const rows = values.map((id) => ({ id, detail: [new Map([[id, { value: id }]])] }));
  const options = { keys: ['id'], numericMode: 'float64', runRows: 2 };
  assert.throws(() => diffRows(rows, rows, { keys: ['id'] }), /finite number/);
  assert.throws(() => diffRows([], [], { keys: ['id'], numericMode: 'number' }), /numericMode/);
  assert.equal((await diffSorted(rows, rows, options)).matched, rows.length);
  const result = await diffUnordered(rows.slice().reverse(), [], options);
  assert.deepEqual(
    result.samples.map((s) => s.key.id),
    values,
  );
  assert.equal(result.leftDuplicates, 0);
  const payload = values.map((value) => ({ id: 1, entry: new Map([[1, value]]) }));
  const changed = await diffUnordered(
    payload,
    payload.map((row) => (Object.is(row.entry.get(1), NaN) ? { id: 1, entry: new Map([[1, null]]) } : row)),
    options,
  );
  assert.equal(changed.changed, 1);
  assert.deepEqual(changed.samples[0].columns, ['entry']);
  assert.equal(diffRows([{ id: -0 }], [{ id: 0 }], { keys: ['id'] }).equal, true);
});

test('abort, source failure and the duplicate limit close readers and remove private files', async (t) => {
  const temporaryDirectory = await scratch(t);
  const options = { keys: ['id'], temporaryDirectory, runRows: 1 };
  const controller = new AbortController();
  let closed = 0;
  async function* input(abort) {
    try {
      yield { id: 2 };
      yield { id: 1 };
      assert.equal((await readdir(temporaryDirectory)).length, 1);
      if (abort) {
        controller.abort(new Error('cancelled'));
      } else {
        throw new Error('reader failed');
      }
      yield { id: 3 };
    } finally {
      closed++;
    }
  }
  await assert.rejects(diffUnordered(input(false), [], options), /reader failed/);
  await assert.rejects(
    diffUnordered(input(true), [], { ...options, signal: controller.signal }),
    /cancelled/,
  );
  assert.equal(closed, 2);
  const duplicates = Array.from({ length: 48 }, () => ({ id: 0 }));
  await assert.rejects(diffUnordered([], duplicates, { ...options, maxGroupRows: 2 }), /maxGroupRows/);
  await assert.rejects(diffUnordered([], [], { ...options, runRows: 0 }), /runRows/);
  assert.deepEqual(await readdir(temporaryDirectory), []);
});
