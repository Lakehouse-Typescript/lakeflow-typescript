import {
  assertDeliveryCurrent,
  CheckpointError,
  MemoryStore,
  openWriter,
  type CheckpointStore,
  type Writer,
} from '../checkpoints/index.js';
import { checkDeliveries, type DeliveryEvent } from '../verification/index.js';
import { Simulation } from './cluster.js';

type Fault = 'crash' | 'disk-full' | 'partition' | 'lost-reply' | 'takeover';
const faults: Fault[] = ['crash', 'disk-full', 'partition', 'lost-reply', 'takeover'];

/** Use the actual ledger with two simulated sinks that durably deduplicate by token. */
export async function simulateDelivery({
  seed = 1,
  rounds = 4,
  store = new MemoryStore(),
}: {
  seed?: number;
  rounds?: number;
  store?: CheckpointStore;
} = {}) {
  if (!Number.isSafeInteger(rounds) || rounds < 1 || rounds > 250) {
    throw new RangeError('Use 1 to 250 delivery rounds');
  }
  const clock = new Simulation(seed);
  const sinks = ['archive', 'warehouse'];
  const config = { pipeline: 'delivery-simulation', source: 'orders/1', sinks };
  if (await store.read(config.pipeline)) {
    throw new Error('Expected an empty simulation store');
  }
  const history: DeliveryEvent[] = [];
  const committed = new Set<string>();
  let writer: Writer;
  async function claim() {
    writer = await openWriter(store, config);
    history.push({ kind: 'claim', epoch: writer.epoch });
  }
  clock.schedule(0, 'start', claim);
  for (let i = 0; i < rounds; i++) {
    const from = BigInt(i),
      to = from + 1n;
    const batch = { id: 'batch/' + i, digest: 'order/' + i, ranges: [{ partition: 0, from, to }] };
    const fault = faults[Math.floor(clock.random() * faults.length)]!;
    const sink = sinks[Math.floor(clock.random() * sinks.length)]!;
    const time = i * 10 + 1;
    const interrupted = new Error('Injected interruption');
    async function attempt(inject: boolean) {
      const active = writer;
      const result = await active.run(batch, async (delivery) => {
        const target = delivery.sink;
        const fail = inject && target === sink;
        if (fail) {
          if (fault === 'takeover') {
            await claim();
          }
          if (fault === 'partition') {
            clock.partition('client', sink);
          }
          if (fault === 'crash') {
            clock.crash('client');
          }
          if (fault === 'disk-full') {
            clock.diskFull(sink);
          }
        }
        const response = await clock.request(
          'client',
          target,
          batch.id + ' ' + target,
          async () => {
            await assertDeliveryCurrent();
            if (committed.has(delivery.token)) {
              return;
            }
            committed.add(delivery.token);
            history.push({
              kind: 'effect',
              epoch: delivery.epoch,
              sink: target,
              token: delivery.token,
              from,
              to,
            });
          },
          { write: true, loseReply: fail && fault === 'lost-reply' },
        );
        if (response !== 'executed') {
          throw interrupted;
        }
        return delivery.token;
      });
      history.push({ kind: 'ack', epoch: active.epoch, to: result.offsets.get(0)! });
    }
    clock.schedule(time, fault + ' at ' + sink, async () => {
      try {
        await attempt(true);
      } catch (error) {
        if (
          error === interrupted ||
          (fault === 'takeover' && error instanceof CheckpointError && error.code === 'FENCED')
        ) {
          return;
        }
        throw error;
      }
      throw new Error('Injected failure was acknowledged');
    });
    clock.schedule(time + 1 + Math.floor(clock.random() * 7), 'recover ' + batch.id, async () => {
      clock.restart('client');
      clock.partition('client', sink, false);
      clock.diskFull(sink, false);
      if (fault !== 'takeover') {
        await claim();
      }
      await attempt(false);
    });
  }
  const trace = await clock.run();
  const result = checkDeliveries(history, sinks, 0n, BigInt(rounds));
  return { seed, rounds, sinks, history, trace, ...result };
}
