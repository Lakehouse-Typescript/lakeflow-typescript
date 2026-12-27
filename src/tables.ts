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
  readonly lengths: Map<string, number>;
  readonly pending = new Map<string, Pending>();
  private readonly read: (name: string, from: number, to: number) => object[];

  constructor(lengths: Map<string, number>, read: Tables['read']) {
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

  discard(name: string) {
    this.lengths.delete(name);
    this.pending.delete(name);
  }
}
