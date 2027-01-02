import type { RestCatalog, TableIdentifier } from 'iceberg-typescript/rest';
import { realpath } from 'node:fs/promises';
import { isDeepStrictEqual } from 'node:util';
import { policy, StalePlanError } from './model.js';
import type {
  ActionKind,
  ApplyOptions,
  MaintenanceOptions,
  MaintenancePlan,
  MaintenanceResult,
  TableTarget,
} from './model.js';

export { fromOptima, type OptimaSource } from './optima.js';
export { StalePlanError } from './model.js';
export type {
  Format,
  TableTarget,
  Workload,
  MaintenanceOptions,
  MaintenancePlan,
  MaintenanceAction,
  ActionKind,
  ApplyOptions,
  MaintenanceResult,
  TableState,
} from './model.js';

function copyIdentifier(identifier: TableIdentifier): TableIdentifier {
  const { namespace, name } = identifier;
  if (
    !Array.isArray(namespace) ||
    !namespace.length ||
    [...namespace, name].some((n) => typeof n !== 'string' || !n.trim())
  ) {
    throw new TypeError('Provide an Iceberg namespace and table name');
  }
  return { namespace: [...namespace], name };
}

async function resolveTarget(target: TableTarget): Promise<TableTarget> {
  if (!target || !['iceberg', 'delta'].includes(target.format)) {
    throw new TypeError('Choose iceberg or delta');
  }
  if ('identifier' in target) {
    if (target.format !== 'iceberg' || 'path' in target) {
      throw new TypeError('Provide an Iceberg namespace and table name');
    }
    return { format: 'iceberg', identifier: copyIdentifier(target.identifier) };
  }
  if (typeof target.path !== 'string' || !target.path.trim()) {
    throw new TypeError('Provide a local table directory');
  }
  return { format: target.format, path: await realpath(target.path) };
}

async function inspect(
  input: TableTarget,
  options: MaintenanceOptions,
  plannedAt: number,
  expectedSnapshotId?: string | null,
) {
  const settings = policy(options);
  const catalog = options.catalog;
  const target = await resolveTarget(input);
  if ('identifier' in target !== !!catalog) {
    throw new TypeError('Supply a REST catalog with an Iceberg identifier, or use a local directory');
  }
  const { execute, ...analysis } =
    target.format === 'iceberg'
      ? await (
          await import('./iceberg.js')
        ).inspectIceberg(target, settings, plannedAt, catalog, expectedSnapshotId)
      : await (await import('./delta.js')).inspectDelta(target.path, settings);
  const plan: MaintenancePlan = { schemaVersion: 1, plannedAt, target, options: settings, ...analysis };
  return { plan, execute };
}

/** Inspect the latest table state and produce a JSON-serializable preview. */
export async function planMaintenance(
  target: TableTarget,
  options: MaintenanceOptions = {},
): Promise<MaintenancePlan> {
  return (await inspect(target, options, Date.now())).plan;
}

/** A pinned table from the structured content of a Lakehouse MCP response. */
export interface SnapshotSelection {
  identifier: TableIdentifier;
  /** Canonical decimal string, or null for an empty table. */
  snapshotId: string | null;
}

export interface SnapshotPlanOptions extends MaintenanceOptions {
  catalog: RestCatalog;
  /** Maximum number of simultaneous table inspections. Defaults to four. */
  concurrency?: number;
}

/** Plan once per distinct table, in first-seen order, at the reviewed snapshots. */
export async function planSnapshotMaintenance(
  selections: readonly SnapshotSelection[],
  options: SnapshotPlanOptions,
): Promise<MaintenancePlan[]> {
  const { catalog, concurrency = 4 } = options;
  if (!catalog) {
    throw new TypeError('Provide a REST catalog');
  }
  if (!Number.isSafeInteger(concurrency) || concurrency < 1) {
    throw new RangeError('Choose a positive integer concurrency');
  }
  const settings = policy(options);
  const unique = new Map<string, SnapshotSelection>();
  for (const { identifier, snapshotId } of selections) {
    if (
      snapshotId !== null &&
      (typeof snapshotId !== 'string' ||
        !/^(?:0|-?[1-9]\d{0,18})$/.test(snapshotId) ||
        BigInt.asIntN(64, BigInt(snapshotId)).toString() !== snapshotId)
    ) {
      throw new TypeError('Provide snapshotId as a 64-bit decimal string or null');
    }
    const id = copyIdentifier(identifier);
    const key = JSON.stringify([id.namespace, id.name]);
    const previous = unique.get(key);
    if (previous && previous.snapshotId !== snapshotId) {
      throw new StalePlanError('Use one snapshot per table across all pages.');
    }
    if (!previous) {
      unique.set(key, { identifier: id, snapshotId });
    }
  }

  const inputs = [...unique.values()];
  const plans: MaintenancePlan[] = [];
  const plannedAt = Date.now();
  let cursor = 0;
  async function worker() {
    while (cursor < inputs.length) {
      const index = cursor++;
      const { identifier, snapshotId } = inputs[index]!;
      try {
        const { plan } = await inspect(
          { format: 'iceberg', identifier },
          { ...settings, catalog },
          plannedAt,
          snapshotId,
        );
        plans[index] = plan;
      } catch (error) {
        cursor = inputs.length;
        throw error;
      }
    }
  }
  const results = await Promise.allSettled(
    Array.from({ length: Math.min(inputs.length, concurrency) }, worker),
  );
  for (const result of results) {
    if (result.status === 'rejected') throw result.reason;
  }
  return plans;
}

/** Re-derive a trusted preview and apply one action. Every subsequent write needs a fresh plan. */
export async function applyMaintenance<Kind extends ActionKind>(
  input: MaintenancePlan,
  options: ApplyOptions<Kind>,
): Promise<MaintenanceResult<Kind>> {
  const reviewed = structuredClone(input);
  const { action, allowCleanup, allowProtocolChange, catalog } = options;
  const now = Date.now();
  if (
    reviewed?.schemaVersion !== 1 ||
    !Number.isSafeInteger(reviewed.plannedAt) ||
    reviewed.plannedAt > now ||
    now - reviewed.plannedAt > 86_400_000
  ) {
    throw new StalePlanError('Use a plan created in the last 24 hours.');
  }
  const { plan, execute } = await inspect(
    reviewed.target,
    { ...reviewed.options, ...(catalog && { catalog }) },
    reviewed.plannedAt,
  );
  if (!isDeepStrictEqual(plan, reviewed)) {
    throw new StalePlanError();
  }
  const selected = plan.actions.find((a) => a.kind === action);
  if (!selected) {
    throw new Error(`Action ${action} is absent from this plan`);
  }
  if ((action === 'vacuum' || action === 'expire') && allowCleanup !== true) {
    throw new Error('Review the retention candidates and set allowCleanup to true');
  }
  if (selected.kind === 'configure-clustering' && selected.upgradesProtocol && allowProtocolChange !== true) {
    throw new Error('Review Delta writer compatibility and set allowProtocolChange to true');
  }
  const result = await execute(selected);
  return {
    action,
    before: plan.before,
    ...result,
    changed: plan.before.revision !== result.after.revision || !!result.deleted?.length,
  };
}
