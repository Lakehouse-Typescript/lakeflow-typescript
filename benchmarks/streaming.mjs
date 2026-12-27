import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync, statSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { getHeapStatistics } from 'node:v8';
import { Pipeline } from 'lakeflow-typescript';

const total = Number(process.argv[2] ?? 1_000_000);
const batchSize = Number(process.argv[3] ?? 5000);
if (![total, batchSize].every((n) => Number.isSafeInteger(n) && n > 0))
  throw new Error('Expected positive row and batch counts');
const root = mkdtempSync(join(tmpdir(), 'lakeflow-scale-'));
const checkpoint = join(root, 'state.sqlite');
const mib = (n) => Math.round(n / 1048576);
function peakMiB() {
  if (process.platform === 'linux') {
    const kib = readFileSync('/proc/self/status', 'utf8').match(/VmHWM:\s+(\d+)/);
    if (kib) return Math.round(Number(kib[1]) / 1024);
  }
  return Math.round(process.resourceUsage().maxRSS / 1024);
}
try {
  const pipeline = new Pipeline('bench', { checkpoint });
  const input = pipeline.connect('src', {
    id: 'counter',
    read(cursor = 0) {
      const count = Math.min(total - cursor, batchSize);
      return {
        rows: Array.from({ length: count }, (_, i) => ({ id: cursor + i, payload: 'x'.repeat(128) })),
        cursor: cursor + count,
      };
    },
  });
  const out = pipeline.streamingTable('out', input, (rows) => rows.map(({ id }) => ({ id })));
  let delivered = 0;
  const times = [];
  const start = performance.now();
  while (delivered < total) {
    const before = performance.now();
    const update = await pipeline.run();
    const count = await pipeline.deliver('out', out, (batch) => {
      for (const row of batch) assert.equal(row.id, delivered++);
    });
    assert.ok(count > 0 && count <= batchSize);
    assert.equal(update.metrics[1].total, delivered);
    times.push(performance.now() - before);
  }
  const elapsedMs = Math.round(performance.now() - start);
  const recent = times.slice(-5);
  const ingestionPeakMiB = peakMiB();
  const reopened = new Pipeline('bench', { checkpoint });
  let scanned = 0;
  for (const batch of reopened.scan('out', { batchSize })) {
    assert.ok(batch.length <= batchSize);
    for (const row of batch) assert.equal(row.id, scanned++);
  }
  assert.equal(scanned, total);
  console.log(
    JSON.stringify(
      {
        node: process.version,
        total,
        batchSize,
        updates: times.length,
        elapsedMs,
        lastFiveMeanMs: Math.round(recent.reduce((sum, ms) => sum + ms, 0) / recent.length),
        heapLimitMiB: mib(getHeapStatistics().heap_size_limit),
        ingestionPeakMiB,
        peakMiB: peakMiB(),
        checkpointMiB: mib(statSync(checkpoint).size),
        scanned,
      },
      null,
      2,
    ),
  );
} finally {
  rmSync(root, { recursive: true, force: true });
}
