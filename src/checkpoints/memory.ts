import type { CheckpointStore, VersionedValue } from './types.js';

/** A process-local store for tests and ephemeral replays. */
export class MemoryStore implements CheckpointStore {
  readonly #values = new Map<string, VersionedValue>();

  read(key: string): VersionedValue | undefined {
    const entry = this.#values.get(key);
    return entry && { ...entry };
  }

  isCurrent(key: string, version: bigint): boolean {
    return this.#values.get(key)?.version === version;
  }

  compareAndSwap(key: string, expected: bigint | undefined, value: string): boolean {
    if (this.#values.get(key)?.version !== expected) {
      return false;
    }
    this.#values.set(key, { version: (expected ?? 0n) + 1n, value });
    return true;
  }
}
