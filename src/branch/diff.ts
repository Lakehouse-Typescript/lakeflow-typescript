import { Comparison, type Inputs } from './comparison.js';
import { isDeepStrictEqual } from 'node:util';
import { BranchError, type Difference, type RowConflict } from './model.js';

function keyPart(value: unknown) {
  if (Object.is(value, -0)) {
    return ['number', '-0'];
  }
  if (
    typeof value === 'string' ||
    typeof value === 'boolean' ||
    (typeof value === 'number' && Number.isFinite(value))
  ) {
    return value;
  }
  if (typeof value === 'bigint') {
    return ['long', String(value)];
  }
  if (value instanceof Date && Number.isFinite(value.getTime())) {
    return ['date', value.toISOString()];
  }
  if (value instanceof Uint8Array) {
    return ['binary', Buffer.from(value).toString('base64')];
  }
  throw new BranchError('INVALID', 'Choose non-null scalar keys');
}

export async function compare<T>(
  inputs: Inputs,
  keys: readonly string[],
  limit: number,
  consume: (index: Comparison) => T | Promise<T>,
): Promise<T> {
  const index = new Comparison(limit, inputs.sharedBase ?? false);
  try {
    const single = keys.length === 1 ? keys[0] : undefined;
    await index.load(inputs, (row) => {
      if (single && Object.hasOwn(row, single)) {
        const value = row[single];
        if (typeof value === 'bigint') {
          return 'i' + value;
        }
        if (typeof value === 'number' && Number.isFinite(value)) {
          return Object.is(value, -0) ? 'n-0' : 'n' + value;
        }
      }
      return JSON.stringify(keys.map((k) => keyPart(Object.hasOwn(row, k) ? row[k] : undefined)));
    });
    return await consume(index);
  } finally {
    index.close();
  }
}

export function keyColumns(keys: readonly string[]) {
  if (
    !Array.isArray(keys) ||
    !keys.length ||
    new Set(keys).size !== keys.length ||
    [...keys].some((k) => typeof k !== 'string' || !k || !k.isWellFormed())
  ) {
    throw new BranchError('INVALID', 'Choose one or more distinct key columns');
  }
  return [...keys];
}

// Validate the pinned schema even when a scan would yield no rows.
export function checkKeyFields(keys: readonly string[], fields: readonly { name: string; type: unknown }[]) {
  for (const key of keys) {
    const field = fields.find((f) => f.name === key);
    if (!field) {
      throw new BranchError('INVALID', 'Unknown key column ' + key);
    }
    if (typeof field.type !== 'string' || /^(?:file$|vector\()/.test(field.type)) {
      throw new BranchError('INVALID', 'Choose a scalar key column instead of ' + key);
    }
  }
}

export function differences(index: Comparison): Difference[] {
  const changes: Difference[] = [];
  for (const [, before, after] of index.pairs()) {
    if (!before) {
      changes.push({ type: 'insert', after: index.value(after!) });
    } else if (!after) {
      changes.push({ type: 'delete', before: index.value(before) });
    } else if (!isDeepStrictEqual(before, after)) {
      changes.push({ type: 'update', before: index.value(before), after: index.value(after) });
    }
  }
  return changes;
}

export function reconcile(
  index: Comparison,
  keys: readonly string[],
  onConflict: (conflict: RowConflict) => void,
) {
  let replace = false;
  let inserted = false;
  for (const [key, before, after] of index.pairs()) {
    if (isDeepStrictEqual(before, after)) {
      continue;
    }
    const live = index.live(key);
    if (isDeepStrictEqual(live, after)) {
      continue;
    }
    if (isDeepStrictEqual(live, before)) {
      if (before) {
        replace = true;
      } else {
        inserted = true;
      }
      index.apply(key, before, after);
      continue;
    }
    const row = index.value(before ?? after!);
    onConflict({
      key: Object.fromEntries(keys.map((name) => [name, row[name]])),
      base: before ? index.value(before) : null,
      staged: after ? index.value(after) : null,
      current: live ? index.value(live) : null,
    });
  }
  return replace ? 'overwrite' : inserted ? 'append' : undefined;
}
