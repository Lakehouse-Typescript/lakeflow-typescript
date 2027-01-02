import { CheckpointError, type CheckpointStore, type VersionedValue } from '../checkpoints/index.js';

interface Transaction {
  get(key: Uint8Array): Promise<Uint8Array | undefined>;
  set(key: Uint8Array, value: Uint8Array): void;
  clear(key: Uint8Array): void;
}

/** Structural subset shared by the embedded and cluster FoundationDB clients. */
export interface TransactionalDatabase {
  transact<T>(body: (tx: Transaction) => Promise<T>, options: { retryUnknownResult: false }): Promise<T>;
}

const chunkSize = 90000;
const maxBytes = 8_000_000;
const options = { retryUnknownResult: false } as const;
const invalid = () => new CheckpointError('CORRUPT', 'Invalid FoundationDB checkpoint data');

async function header(tx: Transaction, key: string) {
  const raw = await tx.get(Buffer.from(key));
  if (!raw) {
    return;
  }
  const match = /^([1-9][0-9]*):(0|[1-9][0-9]*)$/.exec(Buffer.from(raw).toString('utf8'));
  if (!match || Number(match[2]) > maxBytes) {
    throw invalid();
  }
  return { version: BigInt(match[1]!), size: Number(match[2]) };
}

function part(key: string, index: number) {
  return Buffer.from(key + '/' + index);
}

/** Keep the CAS version and all chunks in one transaction. Each key has its own conflict range. */
export class FoundationDBStore implements CheckpointStore {
  constructor(
    private readonly db: TransactionalDatabase,
    private readonly namespace = 'lakeflow',
  ) {
    if (!namespace || !namespace.isWellFormed()) {
      throw new TypeError('Expected a nonempty namespace');
    }
  }

  private key(name: string) {
    if (!name || !name.isWellFormed()) {
      throw new TypeError('Expected a nonempty checkpoint key');
    }
    const key = JSON.stringify(['lakeflow/checkpoints/1', this.namespace, name]);
    if (Buffer.byteLength(key) > 9990) {
      throw new RangeError('Checkpoint key is too long');
    }
    return key;
  }

  read(name: string): Promise<VersionedValue | undefined> {
    const key = this.key(name);
    return this.db.transact(async (tx) => {
      const meta = await header(tx, key);
      if (!meta) {
        return;
      }
      const parts = await Promise.all(
        Array.from({ length: Math.ceil(meta.size / chunkSize) }, async (_, i) => {
          const value = await tx.get(part(key, i));
          if (value?.length !== Math.min(chunkSize, meta.size - i * chunkSize)) {
            throw invalid();
          }
          return value;
        }),
      );
      return { version: meta.version, value: Buffer.concat(parts).toString('utf8') };
    }, options);
  }

  isCurrent(name: string, version: bigint) {
    const key = this.key(name);
    return this.db.transact(async (tx) => (await header(tx, key))?.version === version, options);
  }

  compareAndSwap(name: string, expected: bigint | undefined, value: string) {
    const key = this.key(name);
    if (!value.isWellFormed()) {
      throw new TypeError('Expected Unicode checkpoint data');
    }
    const bytes = Buffer.from(value);
    if (bytes.length > maxBytes) {
      throw new RangeError('Limit checkpoint data to 8 MB');
    }
    return this.db.transact(async (tx) => {
      const current = await header(tx, key);
      if (current?.version !== expected) {
        return false;
      }
      tx.set(Buffer.from(key), Buffer.from(String((expected ?? 0n) + 1n) + ':' + bytes.length));
      for (let pos = 0; pos < bytes.length; pos += chunkSize) {
        tx.set(part(key, pos / chunkSize), bytes.subarray(pos, pos + chunkSize));
      }
      for (
        let i = Math.ceil(bytes.length / chunkSize);
        i < Math.ceil((current?.size ?? 0) / chunkSize);
        i++
      ) {
        tx.clear(part(key, i));
      }
      return true;
    }, options);
  }
}
