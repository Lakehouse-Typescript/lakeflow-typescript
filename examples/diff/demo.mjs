// After building, run `node examples/diff/demo.mjs` from the repository root.

import assert from 'node:assert/strict';
import { diffRows, diffSorted } from 'lakeflow/diff';

const left = [
  { tenant: 'east', id: 9007199254740992n, amount: 1010n, notes: ['cold'] },
  { tenant: 'east', id: 9007199254740992n, amount: 1050n, notes: ['cold'] },
  { tenant: 'east', id: 9007199254740993n, amount: 2450n, notes: [] },
];
const right = [
  { tenant: 'east', id: '9007199254740992', amount: '10.50', notes: ['cold'] },
  { tenant: 'east', id: '9007199254740992', amount: '10.11', notes: ['cold'] },
  { tenant: 'east', id: '9007199254740993', amount: '24.5', notes: [] },
];
const options = {
  keys: ['tenant', 'id'],
  schema: { id: 'integer', amount: { kind: 'decimal', scale: 2, precision: 18 } },
};
const report = diffRows(left, right, options);
assert.deepEqual(await diffSorted(left, right, options), report);
assert.equal(report.matched, 2);
assert.equal(report.changed, 1);
assert.deepEqual(report.samples[0].columns, ['amount']);
console.log('Matched', report.matched, 'rows. Changed', report.changed, 'amount.');
console.log('Affected order', String(report.samples[0].key.id));
