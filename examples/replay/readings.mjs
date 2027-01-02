// After building, run `node examples/replay/readings.mjs` from the repository root.

import assert from 'node:assert/strict';
import { createPlan, parsePlan, serializePlan, runReplay, checkHistory, checkLatest } from 'lakeflow/replay';
import open from './adapter.mjs';

const events = [
  { tenant: 'north', id: 9007199254740992n, revision: 0, temp_mc: -4100 },
  { tenant: 'north', id: 9007199254740993n, revision: 0, temp_mc: -900 },
  { tenant: 'north', id: 9007199254740992n, revision: 2, temp_mc: -3800 },
  { tenant: 'north', id: 9007199254740992n, revision: 1, temp_mc: -4000 },
  { tenant: 'east', id: 9007199254740992n, revision: 0, temp_mc: 5000 },
  { tenant: 'east', id: 9007199254740992n, revision: 1, deleted: true },
];
const model = {
  key: (row) => [row.tenant, row.id],
  revision: (row) => row.revision,
  deleted: (row) => row.deleted === true,
};
const plan = createPlan(events, {
  seed: 17,
  shuffleWindow: 6,
  duplicateRate: 0.5,
  lostAckRate: 0.6,
  restartRate: 0.5,
});
const portable = parsePlan(serializePlan(plan));
const result = await runReplay(portable, open(), model);
assert(result.ok);
assert(checkHistory(plan, result.history).ok);
console.log(
  'Verified',
  result.actualRows,
  'rows after',
  result.writes,
  'writes and',
  result.restarts,
  'restarts',
);
const stale = checkLatest(events, [events[3], events[1]], model);
assert.deepEqual(
  stale.issues.map((issue) => issue.kind),
  ['stale'],
);
console.log('Controlled mismatch:', stale.issues[0].kind, 'revision', stale.issues[0].actual.revision);
