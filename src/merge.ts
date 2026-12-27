import { keyOf, validateCdc } from './cdc.js';

export interface TableChange extends Record<string, unknown> {
  readonly _change_type: string;
  readonly _commit_version: bigint;
}

/** Collapse a batch from a keyed connector to one complete after-image or delete per key. */
export function mergeRows(
  changes: readonly TableChange[],
  keys: readonly string[],
  columns: readonly string[],
) {
  validateCdc(keys, 1);
  for (const key of keys) if (!columns.includes(key)) throw new Error(`Unknown target key: ${key}`);
  for (const column of columns) {
    if (['_change_type', '_commit_version', '_commit_timestamp', '_snapshot_id'].includes(column))
      throw new Error(`Reserved target column: ${column}`);
  }
  const latest = new Map<string, TableChange>();
  for (const change of changes) {
    const key = keyOf(change, keys);
    if (
      !['delete', 'insert', 'update_postimage'].includes(change._change_type) ||
      typeof change._commit_version !== 'bigint'
    ) {
      throw new Error('Expected keyed table changes');
    }
    const prior = latest.get(key);
    if (prior && change._commit_version <= prior._commit_version)
      throw new Error('Expected one ordered change per key per commit. Use a keyed connector.');
    latest.set(key, change);
  }
  return Array.from(latest.values(), (change) => {
    const values = Object.fromEntries(
      columns.map((column) => {
        if (!Object.hasOwn(change, column)) throw new Error(`Missing target column: ${column}`);
        return [column, change[column]];
      }),
    );
    return { ...values, _change_type: change._change_type };
  });
}
