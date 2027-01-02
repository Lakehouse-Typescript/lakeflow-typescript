import assert from 'node:assert/strict';
import test from 'node:test';
import { comparison } from './compare.mts';

const row = (side: 'before' | 'after', sample: number, elapsedMs: number) => ({
  side,
  sample,
  name: 'vision',
  size: 32,
  ok: true,
  units: 36,
  elapsedMs,
  stages: { decode: elapsedMs / 2 },
  peakMiB: 128,
});

test('paired results count wins by sample, and compare medians across builds', () => {
  const rows = [
    row('before', 1, 40),
    row('after', 1, 25),
    row('after', 2, 30),
    row('before', 2, 20),
    row('before', 3, 60),
    row('after', 3, 50),
  ];
  const result = comparison(rows.toReversed(), 3);
  assert.equal(result?.wins, 2);
  assert.equal(result?.saved, 25);
  assert.equal(result?.before.elapsedMs, 40);
  assert.equal(result?.after.elapsedMs, 30);
});

test('paired savings preserve adjacent measurements when machine speed changes', () => {
  const result = comparison(
    [
      row('before', 1, 100),
      row('after', 1, 75),
      row('after', 2, 500),
      row('before', 2, 50),
      row('before', 3, 1000),
      row('after', 3, 750),
    ],
    3,
  );
  assert.equal(result?.wins, 2);
  assert.equal(result?.paired, 25);
  assert.equal(result?.saved, -400);
});

test('incomplete, repeated, failed or mismatched samples earn no comparison', () => {
  const a = row('before', 1, 10),
    b = row('after', 1, 8);
  assert.equal(comparison([a], 1), undefined);
  assert.equal(comparison([a, b, a, b], 2), undefined);
  assert.equal(comparison([a, { ...b, ok: false }], 1), undefined);
  assert.equal(comparison([a, { ...b, units: 32 }], 1), undefined);
  assert.equal(comparison([a, { ...b, sample: 2 }], 1), undefined);
});
