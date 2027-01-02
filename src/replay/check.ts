import { canonical, capture } from './value.js';

export interface LatestModel<T> {
  /** Composite keys can contain strings, exact integers, binary values and nested data. */
  readonly key: (row: T) => unknown;
  readonly revision: (row: T) => bigint | number;
  /** A latest tombstone removes its key from the expected snapshot. */
  readonly deleted?: (row: T) => boolean;
  /** Compare a projection when the sink adds fields such as ingestion time. */
  readonly project?: (row: T) => unknown;
  /** Bound diagnostic memory. Counts and the verdict include every issue. Default 50. */
  readonly maxIssues?: number;
}

export type IssueKind =
  'conflicting-revision' | 'duplicate' | 'missing' | 'unexpected' | 'stale' | 'ahead' | 'changed';

export interface Issue<T> {
  readonly kind: IssueKind;
  readonly key: unknown;
  readonly expected?: T;
  readonly actual?: T;
}

export interface CheckReport<T> {
  readonly ok: boolean;
  readonly expectedRows: number;
  readonly actualRows: number;
  readonly issueCount: number;
  readonly issues: readonly Issue<T>[];
}

function revision(value: bigint | number): bigint {
  if (typeof value === 'bigint') {
    return value;
  }
  if (!Number.isSafeInteger(value)) {
    throw new TypeError('A revision must be a safe integer or bigint');
  }
  return BigInt(value);
}

interface Version<T> {
  row: T;
  revision: bigint;
  versions?: Map<bigint, T>;
}

// A cursor may reuse a row and its nested buffers on every advance.
function mayReuseRows(rows: Iterable<unknown>): boolean {
  return !Array.isArray(rows) || rows[Symbol.iterator] !== Array.prototype[Symbol.iterator];
}

// Exact integer keys can go straight into Map. Keep -0 and structured keys
// in the tagged codec, and quote strings so they cannot alias encoded values.
function keyIdentity(id: unknown): string | number | bigint {
  if (typeof id === 'bigint' || (typeof id === 'number' && Number.isSafeInteger(id) && !Object.is(id, -0))) {
    return id;
  }
  return typeof id === 'string' ? JSON.stringify(id) : canonical(id);
}

/** Compute the expected state in source order, independent of the fault schedule and sink implementation. */
export function checkLatest<T>(
  events: Iterable<T>,
  actual: Iterable<T>,
  model: LatestModel<T>,
): CheckReport<T> {
  const { key, deleted, project, maxIssues = 50 } = model;
  if (!Number.isSafeInteger(maxIssues) || maxIssues < 0) {
    throw new RangeError('Expected a nonnegative integer maxIssues');
  }
  // A snapshot iterator may also reuse the source array's driver buffer.
  const copySource = mayReuseRows(events) || mayReuseRows(actual);
  const issues: Issue<T>[] = [];
  let issueCount = 0;
  const add = (issue: Issue<T>) => {
    issueCount++;
    if (issues.length < maxIssues) {
      issues.push(capture(issue));
    }
  };
  const isDeleted = (row: T) => deleted?.(row) === true;
  const payload = (row: T) => canonical(project ? project(row) : row);
  const expected = new Map<ReturnType<typeof keyIdentity>, Version<T>>();
  for (const event of events) {
    const row = copySource ? capture(event) : event;
    const id = key(row);
    const identity = keyIdentity(id);
    const v = revision(model.revision(row));
    const prior = expected.get(identity);
    if (!prior) {
      expected.set(identity, { row, revision: v });
      continue;
    }
    // Detect ambiguous old revisions even if a newer correction wins.
    prior.versions ??= new Map([[prior.revision, prior.row]]);
    if (prior.versions.has(v)) {
      const previous = prior.versions.get(v)!;
      if (isDeleted(previous) !== isDeleted(row) || payload(previous) !== payload(row)) {
        add({ kind: 'conflicting-revision', key: id, expected: previous, actual: row });
      }
      continue;
    }
    prior.versions.set(v, row);
    if (v > prior.revision) {
      prior.row = row;
      prior.revision = v;
    }
  }
  for (const [id, version] of expected) {
    delete version.versions;
    if (isDeleted(version.row)) {
      expected.delete(id);
    }
  }
  const observed = new Set<ReturnType<typeof keyIdentity>>();
  let actualRows = 0;
  for (const row of actual) {
    actualRows++;
    const id = key(row);
    const identity = keyIdentity(id);
    if (observed.has(identity)) {
      add({ kind: 'duplicate', key: id, actual: row });
      continue;
    }
    observed.add(identity);
    const match = expected.get(identity);
    if (!match) {
      add({ kind: 'unexpected', key: id, actual: row });
      continue;
    }
    const v = revision(model.revision(row));
    const mismatch =
      v < match.revision
        ? 'stale'
        : v > match.revision
          ? 'ahead'
          : isDeleted(row) || payload(match.row) !== payload(row)
            ? 'changed'
            : undefined;
    if (mismatch) {
      add({ kind: mismatch, key: id, expected: match.row, actual: row });
    }
  }
  for (const [id, match] of expected) {
    if (!observed.has(id)) add({ kind: 'missing', key: key(match.row), expected: match.row });
  }
  return { ok: issueCount === 0, expectedRows: expected.size, actualRows, issueCount, issues };
}
