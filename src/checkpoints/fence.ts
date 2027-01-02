import { AsyncLocalStorage } from 'node:async_hooks';
import { CheckpointError, type Awaitable } from './types.js';

type Guard = () => Promise<void>;
const delivery = new AsyncLocalStorage<Guard>();

/** Carry the owning ledger version through user callbacks, including nested deliveries. */
export async function withFence<T>(check: Guard, write: () => Awaitable<T>): Promise<T> {
  const parent = delivery.getStore();
  let active = true;
  async function guard() {
    if (!active) {
      throw new CheckpointError('FENCED', 'Delivery has finished');
    }
    if (parent) {
      await parent();
    }
    await check();
    if (!active) {
      throw new CheckpointError('FENCED', 'Delivery has finished');
    }
  }
  try {
    return await delivery.run(guard, write);
  } finally {
    active = false;
  }
}

/** Check after pinning the destination. Its native commit must reject a changed parent. */
export function checkFence() {
  return delivery.getStore()?.();
}

/** Require a live delivery after pinning a custom sink's expected version. */
export async function assertDeliveryCurrent(): Promise<void> {
  const guard = delivery.getStore();
  if (!guard) {
    throw new CheckpointError('FENCED', 'Expected an active delivery callback');
  }
  await guard();
}
