import assert from 'node:assert/strict';
import { mkdtemp, readdir, readFile, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { serialize } from 'node:v8';
import { sortedRuns } from '../../dist/diff/runs.js';

test('a same-size spill page with fewer rows fails the merge', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'lakediff-merge-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  async function* input() {
    // At 32 rows per run each page holds two rows.
    for (let i = 0; i < 33; i++) {
      yield 'a';
    }
    const [work] = await readdir(directory);
    const [file] = await readdir(join(directory, work));
    const path = join(directory, work, file);
    const bytes = await readFile(path);
    const length = bytes.readUInt32LE(0);
    const replacement = serialize(['a'.repeat(length - serialize(['']).length)]);
    assert.equal(replacement.length, length);
    replacement.copy(bytes, 4);
    await writeFile(path, bytes);
  }
  await assert.rejects(
    Array.fromAsync(sortedRuns(input(), () => 0, 32, directory)),
    /Invalid sort page row count/,
  );
  assert.deepEqual(await readdir(directory), []);
});

// Each item makes one run. Inspect the remaining files while the final merge is active.
async function finalRuns(t, rows) {
  const directory = await mkdtemp(join(tmpdir(), 'lakediff-merge-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  async function* input() {
    yield* rows;
  }
  const output = [];
  let sizes;
  for await (const row of sortedRuns(input(), () => 0, 1, directory)) {
    if (!sizes) {
      const [work] = await readdir(directory);
      const path = join(directory, work);
      const files = await readdir(path);
      sizes = await Promise.all(files.map(async (file) => (await stat(join(path, file))).size));
    }
    output.push(row);
  }
  assert.deepEqual(output, rows, 'ties must keep their input order across runs');
  assert.deepEqual(await readdir(directory), []);
  return sizes;
}

test('the final merge fills its 16 slots without rewriting extra runs', async (t) => {
  for (const [count, groups] of [
    [16, []],
    [17, [2]],
    [31, [16]],
    [32, [2, 16]],
    [47, [2, 16, 16]],
  ]) {
    const rows = Array.from({ length: count }, (_, i) => String(i).padStart(3, '0'));
    const sizes = await finalRuns(t, rows);
    // Fixed-width strings with one row per page make the file sizes exact row counts.
    const single = Math.min(...sizes);
    const lengths = sizes.map((size) => size / single);
    assert.equal(lengths.length, 16, 'run count ' + count);
    assert.deepEqual(
      lengths.filter((n) => n > 1).sort((a, b) => a - b),
      groups,
    );
  }
});

test('a partial merge combines the smallest adjacent files even in the middle of a tied group', async (t) => {
  const rows = Array.from({ length: 17 }, (_, i) =>
    i === 6 || i === 7 ? String(i) : String(i).padStart(1024, 'x'),
  );
  const sizes = await finalRuns(t, rows);
  assert.equal(sizes.length, 16);
  assert.equal(sizes.filter((bytes) => bytes < 1024).length, 1);
});

test('interleaved runs update only the path from the previous winner', async () => {
  const runs = 16,
    runRows = 64;
  async function* input() {
    for (let i = 0; i < runs; i++) {
      for (let j = 0; j < runRows; j++) {
        yield j * runs + i;
      }
    }
  }
  let comparisons = 0,
    count = 0;
  function compare(a, b) {
    // Ignore comparisons within a run during the initial sorts.
    if (a % runs !== b % runs) {
      comparisons++;
    }
    return a - b;
  }
  for await (const row of sortedRuns(input(), compare, runRows)) {
    assert.equal(row, count++);
  }
  assert.equal(count, runs * runRows);
  // Build 15 internal nodes, then update at most four per row.
  assert.ok(comparisons <= 15 + count * 4, 'merge comparisons: ' + comparisons);
});
