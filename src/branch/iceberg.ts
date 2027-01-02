import { createHash, randomUUID } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import type { RestCatalog, RestTable, TableCommit, TableIdentifier } from 'iceberg-typescript/rest';
import { parseIcebergJson, stringifyIcebergJson } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { BranchError, conflict, type Edit, type Entry, type Row, type Source, type State } from './model.js';
import type { Journal } from './journal.js';
import type { Inputs } from './comparison.js';
import { checkKeyFields } from './diff.js';

type Handle = LocalTable | RestTable;
type IceSource = Extract<Source, { format: 'iceberg' }>;

// A reviewed fast-forward needs every link from the staged head to its base.
// Keep the entire ancestry reachable from this temporary ref until drop().
const reviewAge = 9223372036854775807n;

function requireCatalog(catalog?: RestCatalog) {
  if (!catalog) {
    throw new BranchError('INVALID', 'Connect the REST catalog for this branch');
  }
  return catalog;
}
function catalogId(e: Entry): TableIdentifier {
  if (!('identifier' in e.source)) {
    throw new BranchError('INVALID', 'Expected an Iceberg catalog table');
  }
  return e.source.identifier;
}
function main(t: Handle) {
  return t.currentSnapshot()?.['snapshot-id'] ?? null;
}
function branch(t: Handle, e: Entry) {
  const ref = t.metadata.refs?.[e.ref];
  if (ref && ref.type !== 'branch') {
    conflict(e, 'The staged reference changed type');
  }
  return ref?.['snapshot-id'];
}
function load(source: IceSource, catalog?: RestCatalog) {
  return 'path' in source
    ? LocalTable.open(source.path)
    : requireCatalog(catalog).loadTable(source.identifier);
}

// A metadata restore can reuse schema IDs. Keep field and alias order,
// but allow catalogs to serialize object keys in a different order.
function ordered(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map(ordered);
  }
  if (!value || typeof value !== 'object') {
    return value;
  }
  const record = value as Record<string, unknown>;
  return Object.fromEntries(
    Object.keys(record)
      .sort()
      .map((key) => [key, ordered(record[key])]),
  );
}

function schemaDigest(t: Handle) {
  const mapping = t.properties()['schema.name-mapping.default'];
  let fields: unknown = [];
  if (mapping !== undefined) {
    try {
      fields = parseIcebergJson(mapping);
    } catch (error) {
      if (error instanceof SyntaxError) {
        return;
      }
      throw error;
    }
  }
  return createHash('sha256')
    .update(stringifyIcebergJson(ordered([t.schema, fields])))
    .digest('hex');
}

export async function iceEntry(
  name: string,
  source: IceSource,
  ref: string,
  catalog?: RestCatalog,
): Promise<Entry> {
  const t = await load(source, catalog);
  const uuid = t.uuid();
  if (!uuid || t.metadata['format-version'] < 2) {
    throw new BranchError('INVALID', name + ' requires an Iceberg v2 or v3 table with a UUID');
  }
  const digest = schemaDigest(t);
  if (!digest) {
    throw new BranchError('INVALID', name + ' requires a valid Iceberg name mapping');
  }
  return {
    name,
    source,
    ref,
    uuid,
    base: main(t),
    head: main(t),
    schemaId: t.schema['schema-id'],
    schemaDigest: digest,
  };
}

async function ice(
  e: Entry,
  catalog?: RestCatalog,
  mode: 'review' | 'export' | 'identity' = 'review',
): Promise<Handle> {
  if (e.source.format !== 'iceberg') {
    throw new BranchError('INVALID', 'Expected an Iceberg table');
  }
  const t = await load(e.source, catalog);
  if (t.uuid() !== e.uuid) {
    conflict(e, 'The Iceberg table was replaced');
  }
  if (mode !== 'identity') {
    verifySchema(t, e, mode);
  }
  return t;
}

function verifySchema(t: Handle, e: Entry, mode: 'review' | 'export') {
  if (t.schema['schema-id'] !== e.schemaId || (e.schemaDigest && schemaDigest(t) !== e.schemaDigest)) {
    conflict(e, 'The Iceberg schema or name mapping changed');
  }
  if (!e.schemaDigest && mode === 'review') {
    conflict(e, 'Create a fresh review to pin the Iceberg schema');
  }
}

function metadataGuard(api: RestCatalog, t: Handle, e: Entry) {
  if (!api.supportsMetadataLocationGuard) {
    return {};
  }
  if (t instanceof LocalTable || !t.metadataLocation) {
    conflict(e, 'Missing Iceberg metadata location');
  }
  return { expectedMetadataLocation: t.metadataLocation };
}

export async function pin(e: Entry, catalog?: RestCatalog) {
  let t = await ice(e, catalog);
  if (main(t) !== e.base) {
    conflict(e, 'Main changed during creation');
  }
  let head = e.base;
  if (head === null) {
    // A reference requires a snapshot. Seed an empty table with a private,
    // staged snapshot so that main remains empty until review completes.
    const seed = {
      stageOnly: true,
      commitEmpty: true,
      expectedSnapshotId: null,
      retries: 0,
      snapshotSummary: { 'lakebranch.seed': e.ref },
    };
    t = await t.append([], seed);
    // Older append implementations rely on the caller to check main.
    if (main(t) !== e.base) {
      conflict(e, 'Main changed while staging the empty snapshot');
    }
    head =
      t.metadata.snapshots?.find((s) => s.summary?.['lakebranch.seed'] === e.ref)?.['snapshot-id'] ?? null;
    if (head === null) {
      conflict(e, 'Missing staged snapshot');
    }
  }
  if (t instanceof LocalTable) {
    const id = head;
    await t.transaction(async (tx) => {
      await tx.table.setRef(e.ref, id, 'branch', { maxRefAgeMs: reviewAge, maxSnapshotAgeMs: reviewAge });
    });
  } else {
    const api = requireCatalog(catalog);
    await api.commitTable({
      identifier: catalogId(e),
      ...metadataGuard(api, t, e),
      requirements: [
        { type: 'assert-table-uuid', uuid: e.uuid },
        { type: 'assert-current-schema-id', 'current-schema-id': e.schemaId! },
        { type: 'assert-ref-snapshot-id', ref: 'main', 'snapshot-id': e.base },
        { type: 'assert-ref-snapshot-id', ref: e.ref, 'snapshot-id': null },
      ],
      updates: [
        {
          action: 'set-snapshot-ref',
          'ref-name': e.ref,
          type: 'branch',
          'snapshot-id': head,
          'max-ref-age-ms': reviewAge,
          'max-snapshot-age-ms': reviewAge,
        },
      ],
    });
  }
  e.head = head;
}

function ownsEdit(t: Handle, e: Entry, id: bigint) {
  if (!e.pending) {
    return false;
  }
  const snap = t.metadata.snapshots?.find((v) => v['snapshot-id'] === id);
  return snap?.summary?.['lakebranch.edit'] === e.pending.id && snap['parent-snapshot-id'] === e.head;
}

// A lost response can leave a seed or a pending edit one journal write ahead.
// Every other change belongs to a different writer, even under the same name.
export async function prepareUnpin(e: Entry, catalog?: RestCatalog) {
  const t = await ice(e, catalog, 'identity');
  const head = branch(t, e);
  if (head === undefined) {
    return;
  }
  if (head !== e.head && !ownsEdit(t, e, head)) {
    const seed =
      e.head === null &&
      e.base === null &&
      t.metadata.snapshots?.some(
        (snap) => snap['snapshot-id'] === head && snap.summary?.['lakebranch.seed'] === e.ref,
      );
    if (!seed) {
      conflict(e, 'The staged reference moved. Preserve the external edits before releasing ' + e.ref);
    }
  }
  return async () => {
    if (t instanceof LocalTable) {
      await t.transaction(async (tx) => {
        await tx.table.removeRef(e.ref);
      });
    } else {
      await requireCatalog(catalog).commitTable({
        identifier: catalogId(e),
        requirements: [
          { type: 'assert-table-uuid', uuid: e.uuid },
          { type: 'assert-ref-snapshot-id', ref: e.ref, 'snapshot-id': head },
        ],
        updates: [{ action: 'remove-snapshot-ref', 'ref-name': e.ref }],
      });
    }
  };
}

export async function recoverEdit(s: State, e: Entry, log: Journal, catalog?: RestCatalog) {
  if (!e.pending) {
    return;
  }
  const t = await ice(e, catalog, 'export');
  const id = branch(t, e);
  if (id !== e.head) {
    if (id === undefined || !ownsEdit(t, e, id)) {
      conflict(e, 'Unexpected change to the staged reference');
    }
    e.head = id;
    if (e.edit !== 'overwrite') {
      e.edit = e.pending.edit;
    }
    s.revision = randomUUID();
  }
  delete e.pending;
  log.save(s);
}

export async function writeIce(
  s: State,
  e: Entry,
  edit: Edit,
  rows: Iterable<Row>,
  log: Journal,
  catalog?: RestCatalog,
) {
  const t = await ice(e, catalog);
  assertHead(t, e);
  e.pending = { id: randomUUID(), edit };
  log.save(s);
  const options = {
    branch: e.ref,
    expectedSnapshotId: e.head,
    expectedSchema: t.schema,
    retries: 0,
    snapshotSummary: { 'lakebranch.edit': e.pending.id },
  };
  const written =
    edit === 'append'
      ? await t.append(rows, options)
      : await t.replacePartitions(rows, { ...options, overwriteByRowFilter: true });
  const head = branch(written, e);
  if (head === undefined) {
    conflict(e, 'The staged reference disappeared');
  }
  if (head !== e.head) {
    if (!ownsEdit(written, e, head)) {
      conflict(e, 'Unexpected change to the staged reference');
    }
    e.head = head;
    if (e.edit !== 'overwrite') {
      e.edit = edit;
    }
    s.revision = randomUUID();
  }
  delete e.pending;
  log.save(s);
}

function scanSnapshot(t: Handle, snapshotId: bigint, signal?: AbortSignal) {
  // A rename can leave the snapshot untouched. Use the review schema verified by ice() on every side.
  return t.scan({ snapshotId, useSnapshotSchema: false, signal });
}

export async function* scanIce(
  e: Entry,
  base: boolean,
  catalog?: RestCatalog,
  signal?: AbortSignal,
): AsyncGenerator<Row, void> {
  const t = await ice(e, catalog, 'export');
  assertHead(t, e);
  const snapshotId = base ? e.base : e.head;
  if (snapshotId !== null) {
    yield* scanSnapshot(t, snapshotId, signal);
  }
}

function assertHead(t: Handle, e: Entry) {
  if (branch(t, e) !== e.head || e.head === null) {
    conflict(e, 'The staged reference changed or expired');
  }
  if (e.base !== null && e.base !== e.head) {
    const parents = new Map(t.metadata.snapshots?.map((s) => [s['snapshot-id'], s['parent-snapshot-id']]));
    let current: bigint | undefined = e.head;
    while (current !== e.base) {
      if (current === undefined || !parents.has(current)) {
        conflict(e, 'The reviewed ancestry is unavailable');
      }
      const next = parents.get(current);
      parents.delete(current);
      current = next;
    }
  }
}
function mainTimestamp(t: Handle) {
  return t.metadata['snapshot-log']?.at(-1)?.['timestamp-ms'].toString() ?? null;
}

// Expiration can trim the earlier publication out of the snapshot log.
// A rollback to the original ID still leaves a new main history entry.
function verifyMainHistory(t: Handle, e: Entry) {
  if (
    !e.published &&
    e.mainTimestamp !== undefined &&
    main(t) === e.base &&
    mainTimestamp(t) !== e.mainTimestamp
  ) {
    conflict(e, 'Main returned to the reviewed snapshot after publication started');
  }
}

export async function inspectIce(e: Entry, catalog?: RestCatalog) {
  // A lost commit response can precede a schema change. Prove publication
  // from the reviewed reference and ancestry before checking the read layout.
  const t = await ice(e, catalog, 'identity');
  assertHead(t, e);
  const current = main(t);
  return {
    current,
    mainTimestamp: mainTimestamp(t),
    get confirmed() {
      return current === e.head || t.metadata['snapshot-log']?.some((item) => item['snapshot-id'] === e.head);
    },
    verifySchema: (keys?: readonly string[]) => {
      verifySchema(t, e, 'review');
      verifyMainHistory(t, e);
      if (keys) {
        checkKeyFields(keys, t.schema.fields);
      }
    },
  };
}

type Task = Awaited<ReturnType<LocalTable['planFiles']>>[number];

function contents({ scanContext: _context, ...data }: Task) {
  // The snapshot is different by design. Delete files, sequence numbers,
  // partition specs and every other input to the scan must match.
  return data;
}

function additions(base: Task[], tasks: Task[]) {
  const files = new Map(base.map((task) => [task.file.path, task]));
  if (files.size !== base.length) {
    return;
  }
  const seen = new Set<string>();
  const added: Task[] = [];
  for (const task of tasks) {
    const path = task.file.path;
    if (seen.has(path)) {
      return;
    }
    seen.add(path);
    const before = files.get(path);
    if (!before) {
      added.push(task);
    } else if (!isDeepStrictEqual(contents(before), contents(task))) {
      return;
    } else {
      files.delete(path);
    }
  }
  if (!files.size) {
    return added;
  }
}

async function appendInputs(
  t: LocalTable,
  baseId: bigint,
  head: bigint,
  version: bigint,
  keys: readonly string[],
  preview: boolean,
) {
  const plan = (snapshotId: bigint) => t.planFiles({ snapshotId, useSnapshotSchema: false });
  const read = (snapshotId: bigint, tasks: Task[], columns?: string[][]) =>
    tasks.length
      ? t.scan({ snapshotId, useSnapshotSchema: false, ...(columns ? { columns } : {}) }, tasks)
      : [];
  const base = await plan(baseId);
  const staged = head === baseId ? base : await plan(head);
  const current = version === baseId ? base : version === head ? staged : await plan(version);
  const ours = staged === base ? [] : additions(base, staged);
  const theirs = current === base ? [] : additions(base, current);
  // Preserve main scan order. Fall back to the complete scan when a
  // manifest rewrite interleaves shared files and concurrent appends.
  const blockAt = (offset: number) =>
    base.every((task, i) => task.file.path === current[i + offset]?.file.path);
  const order =
    current === base || blockAt(0)
      ? ('first' as const)
      : blockAt(current.length - base.length)
        ? ('last' as const)
        : undefined;
  if (ours && theirs && (!preview || order)) {
    return {
      version,
      ...(preview && order ? { baseOrder: order } : {}),
      base: read(baseId, base, preview ? undefined : keys.map((key) => [key])),
      staged: read(head, ours),
      current: read(version, theirs),
      sharedBase: true,
    };
  }
  const rows = read(baseId, base);
  return {
    version,
    sharedBase: false,
    base: rows,
    staged: staged === base ? rows : read(head, staged),
    current: current === base ? rows : read(version, current),
  };
}

export async function changesIce(e: Entry, keys: readonly string[], catalog?: RestCatalog): Promise<Inputs> {
  const { base, staged, sharedBase } = await previewIce(e, catalog, keys, 'changes');
  return { base, staged, sharedBase };
}

export async function previewIce(
  e: Entry,
  catalog?: RestCatalog,
  keys?: readonly string[],
  mode: 'preview' | 'changes' | 'rebase' = 'rebase',
) {
  const t = await ice(e, catalog);
  assertHead(t, e);
  const version = mode === 'changes' ? e.base : main(t);
  if (keys) {
    checkKeyFields(keys, t.schema.fields);
  }
  if (
    keys &&
    t instanceof LocalTable &&
    e.base !== null &&
    e.head !== null &&
    version !== null &&
    (e.edit === 'append' || e.head === e.base)
  ) {
    return appendInputs(t, e.base, e.head, version, keys, mode === 'preview');
  }
  const read = (snapshotId: bigint | null): Row[] | AsyncIterable<Row> =>
    snapshotId === null ? [] : scanSnapshot(t, snapshotId);
  const base = read(e.base);
  const staged = e.head === e.base ? base : read(e.head);
  const current = version === e.base ? base : read(version);
  return { version, base, staged, current, sharedBase: false };
}

export async function publishLocal(e: Entry) {
  const t = await ice(e);
  if (!(t instanceof LocalTable)) {
    throw new BranchError('INVALID', 'Expected a local table');
  }
  assertHead(t, e);
  if (main(t) !== e.base) {
    conflict(e, 'Main moved before publication');
  }
  verifyMainHistory(t, e);
  // The outer transaction performs a single metadata CAS. A retrying
  // fast-forward alone could accept a different parent than the reviewed one.
  await t.transaction(async (tx) => {
    await tx.table.fastForwardBranch('main', e.ref, { expectedSnapshotId: e.head! });
  });
}

export async function publishCatalog(entries: Entry[], catalog?: RestCatalog) {
  const api = requireCatalog(catalog);
  const changes: TableCommit[] = [];
  for (const e of entries) {
    const t = await ice(e, api);
    assertHead(t, e);
    const expected = e.published ? e.head : e.base;
    if (main(t) !== expected) {
      conflict(e, 'Main moved before publication');
    }
    verifyMainHistory(t, e);
    changes.push({
      identifier: catalogId(e),
      ...metadataGuard(api, t, e),
      requirements: [
        { type: 'assert-table-uuid', uuid: e.uuid },
        { type: 'assert-current-schema-id', 'current-schema-id': e.schemaId! },
        { type: 'assert-ref-snapshot-id', ref: 'main', 'snapshot-id': expected },
        { type: 'assert-ref-snapshot-id', ref: e.ref, 'snapshot-id': e.head },
      ],
      updates:
        e.edit && !e.published
          ? [
              {
                ...t.metadata.refs?.main,
                action: 'set-snapshot-ref',
                'ref-name': 'main',
                type: 'branch',
                'snapshot-id': e.head!,
              },
            ]
          : [],
    });
  }
  if (changes.length === 1) {
    await api.commitTable(changes[0]!);
  } else {
    await api.commitTransaction(changes);
  }
}
