import type { RestCatalog, TableIdentifier } from 'iceberg-typescript/rest';

export type Row = Record<string, unknown>;
export type Source =
  | { format: 'delta'; path: string }
  | { format: 'iceberg'; path: string }
  | { format: 'iceberg'; identifier: TableIdentifier };
export type Sources = Readonly<Record<string, Source>>;
export interface LakebranchOptions {
  /** Reconnect to the same catalog when reopening a workspace. */
  catalog?: RestCatalog;
  /** Combined snapshot rows kept in memory per comparison. Zero selects SQLite immediately. */
  comparisonRows?: number;
}
export type Status = 'creating' | 'open' | 'merging' | 'merged' | 'dropping';
export type Edit = 'append' | 'overwrite';
export interface BranchInfo {
  name: string;
  id: string;
  createdAt: string;
  status: Status;
  revision: string;
  tables: string[];
  published: string[];
}
export interface TableDiff {
  table: string;
  format: Source['format'];
  /** Snapshot ID for Iceberg and log version for Delta. */
  base: bigint | null;
  head: bigint | null;
  current: bigint | null;
  change: Edit | 'none';
  published: boolean;
  conflict?: string;
}
export interface Report extends BranchInfo {
  ok: boolean;
  atomic: boolean;
  changes: TableDiff[];
}
export interface Review {
  readonly report: Report;
  read(table: string): Promise<Row[]>;
}
export type Validator = (review: Review) => boolean | void | Promise<boolean | void>;
export interface MergeOptions {
  /** Required for multiple independent publication units. */
  allowPartial?: boolean;
  /** Publish only the revision reviewed by the caller. */
  revision?: string;
  /** Return false or throw to veto publication. */
  validate?: Validator;
}
export interface RebaseOptions {
  /** Revision of the original review whose changes should be carried forward. */
  readonly revision: string;
  /** Unique, non-null key columns for each edited table. */
  readonly keys: Readonly<Record<string, readonly string[]>>;
}
/** The operation determines which row images are present. */
export type Difference =
  | { type: 'insert'; before?: never; after: Row }
  | { type: 'delete'; before: Row; after?: never }
  | { type: 'update'; before: Row; after: Row };

/** A missing row on any side is represented by null. */
export interface RowConflict {
  key: Row;
  base: Row | null;
  staged: Row | null;
  current: Row | null;
}

export interface MergePreview {
  table: string;
  revision: string;
  base: bigint | null;
  head: bigint | null;
  current: bigint | null;
  conflicts: RowConflict[];
  /** Main with unambiguous edits applied. Conflicting keys keep their main value. */
  rows: Row[];
}

export class BranchError extends Error {
  override name = 'BranchError';
  constructor(
    readonly code: 'CONFLICT' | 'INVALID' | 'NOT_FOUND' | 'BUSY' | 'PARTIAL' | 'STATE' | 'VALIDATION',
    message: string,
    options?: ErrorOptions,
  ) {
    super(message, options);
  }
}
export interface Entry {
  name: string;
  source: Source;
  uuid: string;
  base: bigint | null;
  head: bigint | null;
  ref: string;
  baseDigest?: string;
  dropToken?: string;
  schemaId?: number;
  schemaDigest?: string;
  mainTimestamp?: string | null;
  edit?: Edit;
  published?: boolean;
  pending?: { id: string; edit: Edit };
  receipt?: { key: string; digest: string };
}
export interface State extends Omit<BranchInfo, 'tables' | 'published'> {
  entries: Entry[];
}
export function info(s: State): BranchInfo {
  return {
    name: s.name,
    id: s.id,
    createdAt: s.createdAt,
    status: s.status,
    revision: s.revision,
    tables: s.entries.map((e) => e.name),
    published: s.entries.filter((e) => e.published).map((e) => e.name),
  };
}
export function conflict(e: Entry, message: string): never {
  throw new BranchError('CONFLICT', e.name + ': ' + message);
}
export function table(s: State, name: string): Entry {
  const found = s.entries.find((e) => e.name === name);
  if (!found) {
    throw new BranchError('NOT_FOUND', 'Unknown table ' + name);
  }
  return found;
}
