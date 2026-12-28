import type { KeyedTables, PendingChanges } from './keyed.js';

/** A table consists of a committed prefix and a pending suffix for this update. */
interface Pending {
  offset: number;
  rows: object[];
}

export const pageSize = 1024;

export function positiveSize(size: number) {
  if (!Number.isSafeInteger(size) || size <= 0) throw new RangeError('Expected a positive batch size');
  return size;
}

export class Tables {
  readonly staged = new Map<string, { offset: number; read: (from: number, to: number) => object[] }>();
  readonly lengths: Map<string, number>;
  readonly pending = new Map<string, Pending>();
  private readonly read: (name: string, from: number, to: number) => object[];

  constructor(
    lengths: Map<string, number>,
    read: Tables['read'],
    readonly keyed: KeyedTables,
  ) {
    this.lengths = lengths;
    this.read = read;
  }

  size(name: string) {
    const length = this.lengths.get(name);
    if (length === undefined) throw new Error(`No committed table: ${name}`);
    return length;
  }

  slice(name: string, from = 0, to = this.size(name)): object[] {
    if (from >= to) return [];
    if (this.keyed.names.has(name)) return this.keyed.slice(name, from, to);
    const staged = this.staged.get(name);
    if (staged && to > staged.offset) {
      const rows = staged.read(Math.max(from, staged.offset), to);
      return from < staged.offset ? this.read(name, from, staged.offset).concat(rows) : rows;
    }
    const write = this.pending.get(name);
    if (!write || write.offset >= to) return this.read(name, from, to);
    const tail = structuredClone(write.rows.slice(Math.max(0, from - write.offset), to - write.offset));
    return from < write.offset ? this.read(name, from, write.offset).concat(tail) : tail;
  }

  write(name: string, rows: object[], append = false) {
    const offset = append ? (this.lengths.get(name) ?? 0) : 0;
    const prior = append && this.pending.get(name);
    if (prior) {
      // A legacy checkpoint stages its original rows for the first paged commit.
      prior.rows = prior.rows.concat(rows);
    } else {
      this.pending.set(name, { offset, rows });
    }
    this.lengths.set(name, offset + rows.length);
    return offset + rows.length;
  }

  writeChanges(name: string, batch: PendingChanges) {
    this.pending.delete(name);
    this.keyed.names.add(name);
    this.keyed.pending.set(name, batch);
    this.lengths.set(name, batch.total);
  }

  discard(name: string) {
    this.lengths.delete(name);
    this.pending.delete(name);
  }
}
