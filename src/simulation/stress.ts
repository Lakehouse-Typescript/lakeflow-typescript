import { Worker } from 'node:worker_threads';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { SqliteStore } from '../checkpoints/sqlite.js';
import { checkRegister, type RegisterOperation } from '../verification/index.js';

/** Exercise separate SQLite connections and real thread scheduling in an isolated directory. */
export async function stressCheckpoints({ workers = 4, rounds = 8 } = {}) {
  if (
    !Number.isSafeInteger(workers) ||
    !Number.isSafeInteger(rounds) ||
    workers < 1 ||
    workers > 32 ||
    rounds < 1 ||
    workers * rounds > 250
  ) {
    throw new RangeError('Use 1 to 32 workers and at most 250 total worker rounds');
  }
  const root = await mkdtemp(join(tmpdir(), 'lakeflow-stress-'));
  const path = join(root, 'progress.db');
  const threads: Worker[] = [];
  const gate = new SharedArrayBuffer(4);
  const started = process.hrtime.bigint();
  let ready = 0;
  try {
    const store = new SqliteStore(path);
    try {
      const histories = await Promise.all(
        Array.from(
          { length: workers },
          (_, i) =>
            new Promise<RegisterOperation[]>((resolve, reject) => {
              const thread = new Worker(new URL('./worker.js', import.meta.url), {
                workerData: { worker: String(i), path, gate, rounds, started },
                execArgv: [],
              });
              threads.push(thread);
              let history: RegisterOperation[] | undefined;
              thread.on('message', (message) => {
                if (message === 'ready') {
                  if (++ready === workers) {
                    const signal = new Int32Array(gate);
                    Atomics.store(signal, 0, 1);
                    Atomics.notify(signal, 0);
                  }
                } else {
                  history = message;
                }
              });
              thread.on('error', reject);
              thread.on('exit', (code) => {
                if (code !== 0 || !history) {
                  reject(new Error('Checkpoint worker exited without a history'));
                } else {
                  resolve(history);
                }
              });
            }),
        ),
      );
      const history = histories.flat();
      const value = store.read('stress')?.value ?? null;
      const end = Number(process.hrtime.bigint() - started);
      history.push({ id: 'final', worker: 'observer', start: end, end, outcome: 'ok', kind: 'read', value });
      return { workers, rounds, history, ...checkRegister(history) };
    } finally {
      store.close();
    }
  } finally {
    await Promise.all(threads.map((thread) => thread.terminate()));
    await rm(root, { recursive: true, force: true });
  }
}
