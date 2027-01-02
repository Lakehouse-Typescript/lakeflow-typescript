import { MemoryStore, type CheckpointStore } from '../checkpoints/index.js';
import { checkRegister, type RegisterOperation } from '../verification/index.js';
import { Simulation } from './cluster.js';
export { Simulation, type TraceEntry } from './cluster.js';
export { stressCheckpoints } from './stress.js';

export interface SimulationOptions {
  seed?: number;
  workers?: number;
  rounds?: number;
  /** Each invocation requires an empty, isolated store. */
  store?: CheckpointStore;
}

/** Competing clients read, attempt a conditional increment, and observe the final durable value. */
export async function simulateCheckpoints({
  seed = 1,
  workers = 3,
  rounds = 4,
  store = new MemoryStore(),
}: SimulationOptions = {}) {
  if (
    !Number.isSafeInteger(workers) ||
    !Number.isSafeInteger(rounds) ||
    workers < 1 ||
    rounds < 1 ||
    workers * rounds > 250
  ) {
    throw new RangeError('Use 1 to 250 total worker rounds');
  }
  const clock = new Simulation(seed);
  const history: RegisterOperation[] = [];
  const key = 'simulation';
  if (await store.read(key)) {
    throw new Error('Expected an empty simulation store');
  }
  const delay = () => 1 + Math.floor(clock.random() * 4);
  function invoke(worker: string, round: number) {
    const start = clock.now;
    const id = worker + '-' + round;
    clock.schedule(delay(), id + ' read', async () => {
      let version: bigint | undefined,
        value: string | null = null;
      const response = await clock.request(worker, 'store', id + ' read request', async () => {
        const entry = await store.read(key);
        version = entry?.version;
        value = entry?.value ?? null;
      });
      history.push({
        id: id + '-get',
        kind: 'read',
        worker,
        start,
        end: clock.now,
        value,
        outcome: response === 'executed' ? 'ok' : 'failed',
      });
      if (response !== 'executed') {
        return;
      }
      const called = clock.now;
      const proposed = String((version ?? 0n) + 1n);
      clock.schedule(delay(), id + ' CAS', async () => {
        let applied = false;
        const outcome = await clock.request(
          worker,
          'store',
          id + ' write request',
          async () => {
            applied = await store.compareAndSwap(key, version, proposed);
          },
          { write: true, loseReply: clock.random() < 0.18 },
        );
        const op = {
          id,
          worker,
          start: called,
          end: clock.now,
          kind: 'cas' as const,
          expected: value,
          value: proposed,
        };
        if (outcome === 'executed') {
          history.push({ ...op, outcome: 'ok', applied });
        } else {
          history.push({ ...op, outcome: outcome === 'lost-reply' ? 'unknown' : 'failed' });
        }
      });
    });
  }
  for (let r = 0; r < rounds; r++) {
    const time = r * 10;
    for (let i = 0; i < workers; i++) {
      clock.schedule(time, 'start ' + i, () => invoke(String(i), r));
    }
    const node = String(Math.floor(clock.random() * workers));
    const fault = Math.floor(clock.random() * 3);
    const change = (enabled: boolean) => {
      if (fault === 0) {
        clock.partition(node, 'store', enabled);
      }
      if (fault === 1) {
        clock.diskFull('store', enabled);
      }
      if (fault === 2) {
        if (enabled) {
          clock.crash(node);
        } else {
          clock.restart(node);
        }
      }
    };
    clock.schedule(time + delay(), ['partition', 'full disk', 'crash'][fault] + ' ' + node, () =>
      change(true),
    );
    clock.schedule(time + 6 + Math.floor(clock.random() * 3), 'recover ' + node, () => change(false));
  }
  const trace = await clock.run();
  const end = clock.now + 1;
  history.push({
    id: 'final',
    worker: 'observer',
    kind: 'read',
    start: end,
    end,
    value: (await store.read(key))?.value ?? null,
    outcome: 'ok',
  });
  return { seed, workers, rounds, history, trace, ...checkRegister(history) };
}
export { simulateDelivery } from './delivery.js';
