import { workerData, parentPort } from 'node:worker_threads';
import { SqliteStore } from '../checkpoints/sqlite.js';
import type { RegisterOperation } from '../verification/index.js';

const { worker, path, gate, rounds, started } = workerData;
const now = () => Number(process.hrtime.bigint() - started);
const history: RegisterOperation[] = [];
const store = new SqliteStore(path);
try {
  parentPort!.postMessage('ready');
  if (Atomics.wait(new Int32Array(gate), 0, 0, 30000) === 'timed-out') {
    throw new Error('Checkpoint worker barrier timed out');
  }
  for (let i = 0; i < rounds; i++) {
    const id = worker + '-' + i;
    const start = now();
    const entry = store.read('stress');
    const end = now();
    const expected = entry?.value ?? null;
    history.push({ worker, id: id + '-get', kind: 'read', value: expected, start, end, outcome: 'ok' });
    const value = String((entry?.version ?? 0n) + 1n);
    const called = now();
    const applied = store.compareAndSwap('stress', entry?.version, value);
    history.push({
      worker,
      id,
      kind: 'cas',
      expected,
      value,
      applied,
      start: called,
      end: now(),
      outcome: 'ok',
    });
  }
  parentPort!.postMessage(history);
} finally {
  store.close();
}
