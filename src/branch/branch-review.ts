import type { RestCatalog } from 'iceberg-typescript/rest';
import type { Journal } from './journal.js';
import { inspectIce, previewIce, scanIce, writeIce } from './iceberg.js';
import {
  clearEmptyOverwrite,
  deltaInputs,
  inspectDelta,
  previewDelta,
  scanDelta,
  writeDelta,
} from './delta.js';
import { checkKeyFields, compare, reconcile } from './diff.js';
import {
  BranchError,
  conflict,
  info,
  type Entry,
  type Report,
  type Row,
  type State,
  type TableDiff,
} from './model.js';

export function scan(e: Entry, log: Journal, base: boolean, catalog?: RestCatalog, signal?: AbortSignal) {
  return e.source.format === 'delta' ? scanDelta(e, base, log, signal) : scanIce(e, base, catalog, signal);
}
export async function read(e: Entry, log: Journal, base: boolean, catalog?: RestCatalog): Promise<Row[]> {
  const result: Row[] = [];
  for await (const row of scan(e, log, base, catalog)) {
    result.push(row);
  }
  return result;
}

function isAtomic(s: State) {
  const units = new Set(
    s.entries.filter((e) => e.edit).map((e) => ('identifier' in e.source ? 'catalog' : e.ref)),
  );
  return units.size <= 1;
}
export async function inspect(s: State, log: Journal, catalog?: RestCatalog): Promise<Report> {
  const changes: TableDiff[] = [];
  for (const e of s.entries) {
    const row: TableDiff = {
      table: e.name,
      format: e.source.format,
      base: e.base,
      head: e.head,
      current: null,
      change: e.edit ?? 'none',
      published: !!e.published,
    };
    try {
      const observed = e.source.format === 'delta' ? await inspectDelta(e) : await inspectIce(e, catalog);
      row.current = observed.current;
      const target = e.source.format === 'delta' ? e.base! + 1n : e.head;
      if (s.status === 'merging' && e.edit && !e.published && observed.confirmed) {
        row.published = e.published = true;
        log.save(s);
      }
      // Recover a durable receipt even when a lost marker blocks the remaining publications.
      if ('verifySchema' in observed) {
        // The last preflight is saved with the transition to merging.
        if (s.status === 'open' && e.edit) {
          e.mainTimestamp = observed.mainTimestamp;
        }
        observed.verifySchema();
      } else if (clearEmptyOverwrite(e, await observed.staged(log))) {
        row.change = 'none';
        log.save(s);
      }
      if (row.current !== (e.published ? target : e.base)) {
        row.conflict = e.published ? 'Main changed after publication' : 'Main has advanced since review';
      }
    } catch (error) {
      if (!(error instanceof BranchError) || error.code !== 'CONFLICT') {
        throw error;
      }
      row.conflict = error.message;
    }
    changes.push(row);
  }
  if (s.status === 'merging') {
    // A catalog transaction publishes all its edits together. A partial
    // observation cannot authorize publishing the remainder independently.
    const remote = changes.filter((_, i) => s.entries[i]!.edit && 'identifier' in s.entries[i]!.source);
    if (remote.some((change) => change.published)) {
      for (const change of remote)
        if (!change.published) change.conflict ??= 'Verify the complete catalog transaction before resuming';
    }
  }
  return { ...info(s), atomic: isAtomic(s), ok: changes.every((change) => !change.conflict), changes };
}
export function requireMatch(report: Report) {
  if (!report.ok) {
    throw new BranchError(
      'CONFLICT',
      report.changes
        .filter((c) => c.conflict)
        .map((c) => c.table + ': ' + c.conflict)
        .join(', '),
    );
  }
}

export async function restage(
  original: Entry,
  next: State,
  target: Entry,
  fields: readonly string[] | undefined,
  limit: number,
  log: Journal,
  catalog?: RestCatalog,
) {
  if (
    original.uuid !== target.uuid ||
    original.schemaId !== target.schemaId ||
    original.schemaDigest !== target.schemaDigest
  ) {
    conflict(original, 'Table identity or schema changed');
  }
  // Check read-only inputs and their pins without materializing rows.
  if (!original.edit) {
    if (original.source.format === 'delta') {
      const { pinned } = await deltaInputs(original, log, target);
      if (fields) {
        checkKeyFields(fields, pinned.schema.fields);
      }
    } else {
      const observed = await inspectIce(original, catalog);
      observed.verifySchema(fields);
      if (observed.current !== target.base) {
        conflict(original, 'Main moved during rebase');
      }
    }
    return;
  }
  const snapshots =
    original.source.format === 'delta'
      ? await previewDelta(original, log, target, fields)
      : await previewIce(original, catalog, fields);
  if (snapshots.version !== target.base) {
    conflict(original, 'Main moved during rebase');
  }
  await compare(snapshots, fields!, limit, async (index) => {
    const edit = reconcile(index, fields!, () =>
      conflict(original, 'Resolve conflicting rows with preview before rebasing'),
    );
    if (!edit) {
      return;
    }
    const rows = index.takeRows(edit === 'append');
    if (target.source.format === 'delta') {
      await writeDelta(next, target, edit, rows, log);
    } else {
      await writeIce(next, target, edit, rows, log, catalog);
    }
  });
}
