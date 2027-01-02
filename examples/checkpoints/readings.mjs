// After building, run `node examples/checkpoints/readings.mjs` from the repository root.

import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fingerprint, kafkaOffsets, kafkaRanges, openWriter } from 'lakeflow/checkpoints';
import { SqliteStore } from 'lakeflow/checkpoints/sqlite';

const dir = await mkdtemp(join(tmpdir(), 'readings-'));
const path = join(dir, 'progress.sqlite');
const options = {
  pipeline: 'refrigeration',
  source: 'warehouse/thermometers/v3',
  sinks: ['archive', 'alerts'],
  start: new Map([[0, 9007199254740992n]]),
};
const readings = [
  { topic: 'temperatures', partition: 0, offset: '9007199254740992', celsius: -4 },
  { topic: 'temperatures', partition: 1, offset: '0', celsius: -6 },
  { topic: 'temperatures', partition: 0, offset: '9007199254740993', celsius: 9 },
];
const batch = {
  id: 'dispatch-17',
  digest: fingerprint(JSON.stringify(readings)),
  ranges: kafkaRanges(readings),
  state: new TextEncoder().encode('{"maximum":9}'),
};

const effects = new Map();
const calls = [];
let loseReply = true;
function persist({ sink, token }) {
  calls.push(sink);
  if (!effects.has(token)) {
    const rows = sink === 'archive' ? readings : readings.filter((reading) => reading.celsius > 2);
    effects.set(token, { rows, receipt: sink + '/17' });
  }
  if (sink === 'alerts' && loseReply) {
    loseReply = false;
    throw new Error('reply lost');
  }
  return effects.get(token).receipt;
}

let store = new SqliteStore(path);
try {
  const writer = await openWriter(store, options);
  await assert.rejects(writer.run(batch, persist), /reply lost/);
  const partial = await writer.snapshot();
  assert.deepEqual(partial.offsets, options.start);
  console.log('Confirmed before restart:', [...partial.pending.receipts.keys()].join(', '));

  store.close();
  store = new SqliteStore(path);
  const resumed = await openWriter(store, options);
  const commit = await resumed.run(batch, persist);
  assert.deepEqual(calls, ['archive', 'alerts', 'alerts']);
  assert.equal(effects.size, 2);
  assert.equal((await resumed.run(batch, persist)).replayed, true);
  console.log('Next offsets:', kafkaOffsets('temperatures', commit.offsets));
  console.log('Restored state:', new TextDecoder().decode((await resumed.snapshot()).state));
} finally {
  store.close();
  await rm(dir, { recursive: true, force: true });
}
