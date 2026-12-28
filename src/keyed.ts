import type { ChangeBatch, KeyGroup, KeyHistory } from './cdc.js';

export type PendingChanges = Omit<ChangeBatch, 'groups'> & {
  groups: Iterable<[string, KeyGroup]> & {
    get(key: string): KeyGroup | undefined;
    values(): Iterable<KeyGroup>;
  };
};

export type VisitGroup = (key: string, ordinal: number, count: number, rows: () => object[]) => boolean;

/** A change table keeps first-seen key order, even across deletion and reinsertion. */
export class KeyedTables {
  readonly pending = new Map<string, PendingChanges>();
  private readonly positions = new Map<string, { ordinal: number; start: number }>();

  constructor(
    readonly names: Set<string>,
    private readonly lookup: (
      name: string,
      keys: Iterable<string>,
      part: 'events' | 'output',
    ) => Map<string, KeyGroup>,
    private readonly scan: (name: string, ordinal: number, visit: VisitGroup) => void,
  ) {}

  history(name: string, keys: Iterable<string>): Map<string, KeyHistory> {
    return this.lookup(name, keys, 'events');
  }

  outputs(name: string, keys: Iterable<string>) {
    return this.lookup(name, keys, 'output');
  }

  slice(name: string, from: number, to: number) {
    const pending = this.pending.get(name);
    const position = !pending && this.positions.get(name);
    const seek = position && position.start <= from ? position : { start: 0, ordinal: 0 };
    let start = seek.start;
    const result: object[] = [];
    const append = (ordinal: number, count: number, load: () => object[]) => {
      const end = start + count;
      if (end > from && count) {
        const rows = load();
        if (rows.length !== count) throw new Error(`Invalid CDC group for ${name}`);
        for (let index = Math.max(start, from); index < Math.min(end, to); index++)
          result.push(rows[index - start]!);
      }
      if (end >= to && !pending) {
        this.positions.set(name, end === to ? { ordinal: ordinal + 1, start: end } : { ordinal, start });
      }
      start = end;
      return end < to;
    };
    const addGroup = (group: KeyGroup) => append(group.ordinal, group.count, () => group.rows);
    if (pending?.start !== 0) {
      this.scan(name, seek.ordinal, (key, ordinal, count, load) => {
        const updated = pending?.groups.get(key);
        return updated ? addGroup(updated) : append(ordinal, count, load);
      });
    }
    // A downstream view can read this update's changes before the transaction commits.
    if (pending && start < to) {
      for (const group of pending.groups.values()) {
        if (group.ordinal >= pending.start && !addGroup(group)) break;
      }
    }
    if (result.length !== to - from) throw new Error(`Missing CDC rows for ${name}`);
    return structuredClone(result);
  }
}
