import type { Id, PageOptions, Snapshot, Ranking } from './types.js';

export function check(condition: unknown, message: string): asserts condition {
  if (!condition) {
    throw new TypeError(message);
  }
}
export function integer(n: number, name: string, min = 0) {
  if (!Number.isSafeInteger(n) || n < min) {
    throw new RangeError(name + ' must be a safe integer of at least ' + min);
  }
  return n;
}
export function identity(value: Id): string | bigint {
  if (typeof value === 'number') {
    if (!Number.isSafeInteger(value)) {
      throw new RangeError('Use a bigint or string for an exact ID outside the safe integer range');
    }
    return BigInt(value);
  }
  check(
    typeof value === 'bigint' || (typeof value === 'string' && value.length > 0),
    'Expected a nonempty string or an integer ID',
  );
  return value;
}
export function snapshot(value: Snapshot) {
  check(value !== undefined && value !== null, 'A snapshot is required');
  if (typeof value === 'string') {
    check(value.trim().length > 0, 'A snapshot is required');
  }
  identity(value);
  return value;
}
export function window({ offset = 0, limit = 10 }: PageOptions) {
  integer(offset, 'offset');
  integer(limit, 'limit');
  const end = integer(offset + limit, 'offset + limit');
  return { offset, limit, end };
}
export function candidateDepth(options: PageOptions & { readonly candidates?: number }) {
  const { limit, end } = window(options);
  const depth = integer(options.candidates ?? Math.max(end, 100), 'candidates', 1);
  // The union of disjoint rankings can extend past each individual source's depth.
  check(depth >= limit, 'Candidate depth must cover the page size');
  return depth;
}
function identifier(name: string, seen: Set<string>) {
  check(typeof name === 'string' && name.trim().length > 0, 'Expected a source name');
  check(!seen.has(name), 'Duplicate source name ' + name);
  seen.add(name);
}

export function validateSource(r: Pick<Ranking, 'name' | 'weight' | 'order'>, names: Set<string>) {
  identifier(r.name, names);
  check(
    r.weight === undefined || (Number.isFinite(r.weight) && r.weight >= 0),
    'Invalid weight in ' + r.name,
  );
  check(
    r.order === undefined || r.order === 'asc' || r.order === 'desc',
    'Invalid sort direction for ' + r.name,
  );
}

export function visible<I extends Id>(filter: (id: I) => boolean, id: I) {
  const keep = filter(id);
  check(typeof keep === 'boolean', 'Expected a synchronous boolean filter');
  return keep;
}
