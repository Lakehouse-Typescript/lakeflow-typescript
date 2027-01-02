import assert from 'node:assert/strict';
import { diffSorted } from 'lakeflow/diff';

const count = Number(process.argv[2] ?? 100_000);
if (!Number.isSafeInteger(count) || count < 1) {
  throw new RangeError('Use a positive row count');
}

function* rows(delta) {
  // A cursor can reuse its row between reads.
  const row = { tenant: 'north', id: 0n, amount: 0n, note: 'test' };
  for (let i = 0; i < count; ++i) {
    row.id = 9007199254740992n + BigInt(i);
    row.amount = BigInt(i) + (i % 997 === 0 ? delta : 0n);
    yield row;
  }
}

for (let run = 0; run < 4; ++run) {
  const start = performance.now();
  const result = await diffSorted(rows(0n), rows(1n), { keys: ['tenant', 'id'], maxSamples: 3 });
  assert.equal(result.changed, Math.ceil(count / 997));
  assert.equal(result.matched, count - result.changed);
  const expected = [0n, 997n, 1994n].filter((n) => n < count).map((n) => 9007199254740992n + n);
  assert.deepEqual(
    result.samples.map((sample) => sample.left.id),
    expected,
  );
  console.log(
    JSON.stringify({
      count,
      run,
      changed: result.changed,
      ms: +(performance.now() - start).toFixed(1),
      peakRssKiB: process.resourceUsage().maxRSS,
    }),
  );
}
