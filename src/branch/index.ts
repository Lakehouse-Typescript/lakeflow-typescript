import { randomUUID } from 'node:crypto';
import { realpath } from 'node:fs/promises';
import { resolve } from 'node:path';
import { openTable } from 'delta-typescript';
import type { RestCatalog } from 'iceberg-typescript/rest';
import { captureRows } from './capture.js';
import { branchId, lease, locked, type Journal } from './journal.js';
import {
  changesIce,
  iceEntry,
  pin,
  previewIce,
  publishCatalog,
  publishLocal,
  recoverEdit,
  prepareUnpin,
  writeIce,
} from './iceberg.js';
import {
  changesDelta,
  deltaSnapshotDigest,
  pinDelta,
  previewDelta,
  prepareUnpinDelta,
  publishDelta,
  writeDelta,
} from './delta.js';
import { compare, differences, keyColumns, reconcile } from './diff.js';
import {
  BranchError,
  info,
  table,
  type BranchInfo,
  type Edit,
  type Entry,
  type LakebranchOptions,
  type MergeOptions,
  type MergePreview,
  type RebaseOptions,
  type Report,
  type Row,
  type Source,
  type Sources,
  type State,
  type TableDiff,
  type Validator,
} from './model.js';
import { inspect, read, requireMatch, restage, scan } from './branch-review.js';

export { BranchError } from './model.js';
export type {
  BranchInfo,
  Difference,
  Edit,
  LakebranchOptions,
  MergeOptions,
  MergePreview,
  RebaseOptions,
  Report,
  Review,
  Row,
  RowConflict,
  Source,
  Sources,
  Status,
  TableDiff,
  Validator,
} from './model.js';

function valid(name: string) {
  if (
    typeof name !== 'string' ||
    !name.trim() ||
    !name.isWellFormed() ||
    name.length > 255 ||
    name.includes('\0')
  ) {
    throw new BranchError('INVALID', 'Provide a valid Unicode name of 1 to 255 characters');
  }
}
async function entry(name: string, source: Source, catalog?: RestCatalog): Promise<Entry> {
  valid(name);
  const ref = 'lakebranch_' + randomUUID().replaceAll('-', '');
  if (source && typeof source === 'object') {
    if (
      'path' in source &&
      typeof source.path === 'string' &&
      source.path.trim() &&
      !('identifier' in source)
    ) {
      const path = await realpath(source.path);
      if (source.format === 'delta') {
        const t = await openTable(path);
        return {
          name,
          source: { format: 'delta', path },
          uuid: t.metadata.id,
          base: t.version,
          baseDigest: deltaSnapshotDigest(t),
          head: t.version,
          ref,
        };
      }
      if (source.format === 'iceberg') {
        return iceEntry(name, { format: 'iceberg', path }, ref, catalog);
      }
    } else if (
      source.format === 'iceberg' &&
      'identifier' in source &&
      source.identifier &&
      !('path' in source)
    ) {
      const { namespace, name: tableName } = source.identifier;
      valid(tableName);
      if (!Array.isArray(namespace)) {
        throw new BranchError('INVALID', 'Use a namespace array');
      }
      for (const component of namespace) {
        valid(component);
      }
      return iceEntry(name, { format: 'iceberg', identifier: { namespace, name: tableName } }, ref, catalog);
    }
  }
  throw new BranchError('INVALID', 'Choose an Iceberg or Delta path, or an Iceberg identifier for ' + name);
}

async function remove(s: State, log: Journal, catalog?: RestCatalog) {
  // Check every source before retiring any pin. A failed preflight keeps
  // the review usable while its owner restores or relocates external edits.
  const release: (() => Promise<void>)[] = [];
  for (const e of s.entries) {
    const action =
      e.source.format === 'iceberg' ? await prepareUnpin(e, catalog) : await prepareUnpinDelta(e);
    if (action) {
      release.push(action);
    }
  }
  s.status = 'dropping';
  log.save(s);
  for (const unpin of release) {
    await unpin();
  }
  await log.remove(s);
}

function checkSources(name: string, tables: Sources) {
  valid(name);
  if (name === 'main') {
    throw new BranchError('INVALID', 'Choose a branch name other than main');
  }
  if (!tables || typeof tables !== 'object' || Array.isArray(tables) || !Object.keys(tables).length) {
    throw new BranchError('INVALID', 'Choose at least one source table');
  }
}

// Keep the journal in its cleanup-only state until every table is staged.
async function createReview(
  name: string,
  tables: Sources,
  log: Journal,
  catalog?: RestCatalog,
  stage?: (s: State) => Promise<void>,
) {
  if (log.find(name)) {
    throw new BranchError('CONFLICT', 'Branch already exists for ' + name);
  }
  const entries: Entry[] = [];
  for (const [alias, source] of Object.entries(tables)) {
    const next = await entry(alias, source, catalog);
    if (entries.some((e) => e.uuid === next.uuid)) {
      throw new BranchError('INVALID', 'Register each source once');
    }
    entries.push(next);
  }
  const s: State = {
    name,
    id: randomUUID(),
    revision: randomUUID(),
    status: 'creating',
    createdAt: new Date().toISOString(),
    entries,
  };
  log.save(s);
  try {
    for (const e of entries) {
      if (e.source.format === 'iceberg') {
        await pin(e, catalog);
      } else {
        await pinDelta(e);
      }
      log.save(s);
    }
    await stage?.(s);
    s.status = 'open';
    log.save(s);
    return s;
  } catch (error) {
    try {
      await remove(s, log, catalog);
    } catch (cleanup) {
      throw new AggregateError(
        [error, cleanup],
        'Branch setup stopped. Reopen and drop the branch to finish cleanup.',
      );
    }
    throw error;
  }
}

const defaultComparisonRows = 262144;

/** A local review journal. Only the authenticated catalog client stays in memory. */
export class Lakebranch {
  readonly directory: string;
  readonly #catalog: RestCatalog | undefined;
  readonly #comparisonRows: number;
  constructor(directory: string, options: LakebranchOptions = {}) {
    if (typeof directory !== 'string' || !directory.trim()) {
      throw new BranchError('INVALID', 'Choose a workspace directory');
    }
    this.directory = resolve(directory);
    this.#catalog = options.catalog;
    this.#comparisonRows = options.comparisonRows ?? defaultComparisonRows;
    if (!Number.isSafeInteger(this.#comparisonRows) || this.#comparisonRows < 0) {
      throw new BranchError('INVALID', 'Choose a non-negative integer for comparisonRows');
    }
  }

  list(): Promise<BranchInfo[]> {
    return locked(this.directory, async (log) => log.list().map(info));
  }

  open(name: string): Branch {
    valid(name);
    return new Branch(
      this.directory,
      name,
      this.#catalog,
      branchId(this.directory, name),
      this.#comparisonRows,
    );
  }

  async create(name: string, tables: Sources): Promise<Branch> {
    checkSources(name, tables);
    const input = structuredClone(tables);
    return locked(this.directory, async (log) => {
      const s = await createReview(name, input, log, this.#catalog);
      return new Branch(this.directory, name, this.#catalog, s.id, this.#comparisonRows);
    });
  }
}

export class Branch {
  readonly #directory: string;
  readonly #catalog: RestCatalog | undefined;
  readonly #comparisonRows: number;
  readonly #id: string | null;
  /** @internal */
  constructor(
    directory: string,
    readonly name: string,
    catalog?: RestCatalog,
    id: string | null = null,
    comparisonRows = defaultComparisonRows,
  ) {
    this.#directory = directory;
    this.#catalog = catalog;
    this.#id = id;
    this.#comparisonRows = comparisonRows;
  }
  async #state(log: Journal, cleanup: boolean) {
    const s = log.find(this.name);
    if (!s || s.id !== this.#id) {
      throw new BranchError('NOT_FOUND', 'Unknown or replaced branch ' + this.name);
    }
    if (!cleanup) {
      if (s.status === 'creating' || s.status === 'dropping') {
        throw new BranchError('STATE', 'Drop this incomplete branch to finish cleanup');
      }
      for (const e of s.entries) {
        if (e.pending) await recoverEdit(s, e, log, this.#catalog);
      }
    }
    return s;
  }
  async #use<T>(fn: (s: State, log: Journal) => Promise<T>, cleanup = false): Promise<T> {
    return locked(this.#directory, async (log) => fn(await this.#state(log, cleanup), log));
  }

  /** Iteration holds the workspace lease until completion, cancellation or return. */
  async *scan(
    name: string,
    options: { base?: boolean; signal?: AbortSignal } = {},
  ): AsyncGenerator<Row, void> {
    const { signal, base = false } = options;
    signal?.throwIfAborted();
    const session = lease(this.#directory);
    try {
      const s = await this.#state(session.journal, false);
      yield* scan(table(s, name), session.journal, base, this.#catalog, signal);
    } finally {
      session.close();
    }
  }
  read(name: string): Promise<Row[]> {
    return this.#use((s, log) => read(table(s, name), log, false, this.#catalog));
  }
  readBase(name: string): Promise<Row[]> {
    return this.#use((s, log) => read(table(s, name), log, true, this.#catalog));
  }
  async #write(name: string, edit: Edit, input: readonly object[]) {
    const rows = captureRows(input);
    return this.#use(async (s, log) => {
      if (s.status !== 'open') {
        throw new BranchError('STATE', 'Create a fresh branch for new edits');
      }
      const e = table(s, name);
      if (edit === 'append' && !rows.length) {
        return;
      }
      if (e.source.format === 'delta') {
        await writeDelta(s, e, edit, rows, log);
      } else {
        await writeIce(s, e, edit, rows, log, this.#catalog);
      }
    });
  }
  append(name: string, rows: readonly object[]) {
    return this.#write(name, 'append', rows);
  }
  overwrite(name: string, rows: readonly object[]) {
    return this.#write(name, 'overwrite', rows);
  }
  diff(): Promise<TableDiff[]> {
    return this.#use(async (s, log) => (await inspect(s, log, this.#catalog)).changes);
  }
  async changes(name: string, keys: readonly string[]) {
    const fields = keyColumns(keys);
    return this.#use(async (s, log) => {
      const e = table(s, name);
      const inputs =
        e.source.format === 'delta'
          ? await changesDelta(e, log, fields)
          : await changesIce(e, fields, this.#catalog);
      return compare(inputs, fields, this.#comparisonRows, differences);
    });
  }
  /** Compare the pinned, staged and current snapshots without publishing or rebasing. */
  async preview(name: string, keys: readonly string[]): Promise<MergePreview> {
    const fields = keyColumns(keys);
    return this.#use(async (s, log) => {
      if (s.status !== 'open') {
        throw new BranchError('STATE', 'Preview an open review before publication');
      }
      const e = table(s, name);
      const snapshots =
        e.source.format === 'delta'
          ? await previewDelta(e, log, undefined, fields)
          : await previewIce(e, this.#catalog, fields, 'preview');
      const conflicts: MergePreview['conflicts'] = [];
      const rows = await compare(snapshots, fields, this.#comparisonRows, (index) => {
        reconcile(index, fields, (item) => conflicts.push(item));
        return [...index.rows()];
      });
      return {
        table: e.name,
        revision: s.revision,
        base: e.base,
        head: e.head,
        current: snapshots.version,
        rows,
        conflicts,
      };
    });
  }
  /** Replay disjoint edits in a new private review. Publication remains a separate step. */
  async rebase(name: string, options: RebaseOptions): Promise<Branch> {
    const { revision, keys } = options ?? {};
    if (
      typeof revision !== 'string' ||
      !revision ||
      !keys ||
      typeof keys !== 'object' ||
      Array.isArray(keys)
    ) {
      throw new BranchError('INVALID', 'Supply a review revision and keys by table');
    }
    const fields = new Map(Object.entries(keys).map(([alias, columns]) => [alias, keyColumns(columns)]));
    return this.#use(async (s, log) => {
      if (s.status !== 'open') {
        throw new BranchError('STATE', 'Rebase an open review before publication');
      }
      if (revision !== s.revision) {
        throw new BranchError('CONFLICT', 'Review the latest branch revision');
      }
      for (const alias of fields.keys()) {
        table(s, alias);
      }
      for (const e of s.entries) {
        if (e.edit && !fields.has(e.name)) {
          throw new BranchError('INVALID', 'Supply keys for ' + e.name);
        }
      }
      const sources = Object.fromEntries(s.entries.map((e) => [e.name, e.source]));
      checkSources(name, sources);
      const fresh = await createReview(name, sources, log, this.#catalog, async (next) => {
        for (const target of next.entries) {
          const original = table(s, target.name);
          await restage(
            original,
            next,
            target,
            fields.get(target.name),
            this.#comparisonRows,
            log,
            this.#catalog,
          );
        }
        requireMatch(await inspect(next, log, this.#catalog));
      });
      return new Branch(this.#directory, name, this.#catalog, fresh.id, this.#comparisonRows);
    });
  }

  async #review(s: State, log: Journal, validate?: Validator, requireAtomic = false) {
    let report = await inspect(s, log, this.#catalog);
    if (requireAtomic && !report.atomic) {
      throw new BranchError(
        'PARTIAL',
        'Independent commits require allowPartial: true. Each unit is durable and resumable.',
      );
    }
    if (validate && report.ok) {
      const accepted = await validate({
        report: structuredClone(report),
        read: (name) => read(table(s, name), log, false, this.#catalog),
      });
      if (accepted === false) {
        throw new BranchError('VALIDATION', 'Review validation declined publication');
      }
      report = await inspect(s, log, this.#catalog);
    }
    return report;
  }
  check(validate?: Validator): Promise<Report> {
    return this.#use((s, log) => this.#review(s, log, validate));
  }

  /** Repeating this call after interruption resumes the same review. */
  async merge(options: MergeOptions = {}): Promise<BranchInfo> {
    const { revision, validate, allowPartial } = options;
    return this.#use(async (s, log) => {
      if (revision !== undefined && revision !== s.revision) {
        throw new BranchError('CONFLICT', 'Review the latest branch revision');
      }
      if (s.status === 'merged') {
        return info(s);
      }
      requireMatch(await this.#review(s, log, validate, allowPartial !== true));
      s.status = 'merging';
      log.save(s);
      const remote = s.entries.filter((e) => 'identifier' in e.source);
      if (remote.some((e) => e.edit && !e.published)) {
        await publishCatalog(remote, this.#catalog);
        for (const e of remote) {
          if (e.edit) e.published = true;
        }
        log.save(s);
      }
      for (const e of s.entries) {
        if (e.edit && !e.published) {
          requireMatch(await inspect(s, log, this.#catalog));
          if (e.published) continue;
          if (e.source.format === 'delta') await publishDelta(s, e, log);
          else await publishLocal(e);
          e.published = true;
          log.save(s);
        }
      }
      s.status = 'merged';
      log.save(s);
      return info(s);
    });
  }

  drop(options: { abandon?: boolean } = {}): Promise<void> {
    return this.#use(async (s, log) => {
      if (s.status === 'merging' && options.abandon !== true) {
        throw new BranchError('STATE', 'Resume merge or explicitly abandon the remaining publications');
      }
      await remove(s, log, this.#catalog);
    }, true);
  }
}
