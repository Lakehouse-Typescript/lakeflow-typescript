import type { RestCatalog, TableIdentifier } from 'iceberg-typescript/rest';
export type Format = 'iceberg' | 'delta';
export type TableTarget =
  { format: Format; path: string } | { format: 'iceberg'; identifier: TableIdentifier };

export interface Workload {
  format: Format;
  version: string;
  scans: number;
  bytesConsidered: number;
  bytesSelected: number;
  columns: readonly string[];
}

export interface MaintenanceOptions {
  /** Connect separately on each call. The catalog stays out of the serialized plan. */
  catalog?: RestCatalog;
  /** Minimum number of files to trigger ordinary compaction. */
  minFiles?: number;
  /** Iceberg output target. Delta uses maxRowsPerFile. */
  targetFileSizeBytes?: number;
  maxRowsPerFile?: number;
  /** Limit compressed rewrite input. Delta uses the whole active table as an upper bound. */
  maxRewriteBytes?: number;
  /** Explicit top-level columns take priority over workload recommendations. */
  clusterBy?: readonly string[];
  workload?: Workload;
  /** Include snapshot expiration or a Delta vacuum inventory in the preview. */
  cleanup?: boolean;
  retentionHours?: number;
  retainLast?: number;
  /** Request a fresh Delta row and null count even when file statistics exist. */
  analyze?: boolean;
}

export interface TableState {
  id: string;
  /** Iceberg snapshot ID or Delta log version. */
  version: string;
  /** Opaque Iceberg metadata location or Delta snapshot fingerprint. */
  revision: string;
  files: number;
  bytes: number;
}

export type MaintenanceAction = { reason: string } & (
  | { kind: 'compact'; inputFiles: number; inputBytes: number }
  | {
      kind: 'cluster';
      inputFiles: number;
      inputBytes: number;
      columns: string[];
      strategy: 'z-order' | 'delta';
    }
  | { kind: 'configure-clustering'; columns: string[]; upgradesProtocol: boolean }
  | { kind: 'stats'; operation: 'write-partition-statistics' | 'scan-visible-rows' }
  | { kind: 'expire'; snapshotIds: string[]; olderThan: number; retainLast: number }
  | { kind: 'vacuum'; candidates: { path: string; size: number; modifiedAt: number }[] }
);

export type ActionKind = MaintenanceAction['kind'];
export interface MaintenancePlan {
  schemaVersion: 1;
  plannedAt: number;
  target: TableTarget;
  options: Required<Omit<MaintenanceOptions, 'workload' | 'catalog'>> & { workload?: Workload };
  before: TableState;
  actions: MaintenanceAction[];
  notes: string[];
}

export interface ApplyOptions<Kind extends ActionKind = ActionKind> {
  catalog?: RestCatalog;
  action: Kind;
  allowCleanup?: boolean;
  allowProtocolChange?: boolean;
}

export interface MaintenanceResult<Kind extends ActionKind = ActionKind> {
  action: Kind;
  before: TableState;
  after: TableState;
  changed: boolean;
  deleted?: string[];
  statistics?: { rows: string; nullCounts: Record<string, string> };
}

export class StalePlanError extends Error {
  override name = 'StalePlanError';
  constructor(message = 'The table or maintenance candidates changed. Create a fresh plan.') {
    super(message);
  }
}

export type Policy = MaintenancePlan['options'];
export interface Inspection {
  before: TableState;
  actions: MaintenanceAction[];
  notes: string[];
  execute(action: MaintenanceAction): Promise<Pick<MaintenanceResult, 'after' | 'deleted' | 'statistics'>>;
}

function integer(name: string, value: number, min = 1, max = Number.MAX_SAFE_INTEGER) {
  if (!Number.isSafeInteger(value) || value < min || value > max) {
    throw new RangeError(`${name} must be an integer from ${min} to ${max}`);
  }
  return value;
}

function flag(name: string, value = false) {
  if (typeof value !== 'boolean') {
    throw new TypeError(`${name} must be a boolean`);
  }
  return value;
}

function keys(value: readonly string[]) {
  if (
    !Array.isArray(value) ||
    value.length > 4 ||
    value.some((k) => typeof k !== 'string' || !k.trim()) ||
    new Set(value.map((k) => k.toLowerCase())).size !== value.length
  ) {
    throw new TypeError('Choose up to four distinct top-level clustering columns');
  }
  return [...value];
}

export function policy(options: MaintenanceOptions): Policy {
  const { workload } = options;
  if (
    workload &&
    (!['iceberg', 'delta'].includes(workload.format) ||
      typeof workload.version !== 'string' ||
      workload.bytesSelected > workload.bytesConsidered)
  ) {
    throw new TypeError('Invalid workload');
  }
  return {
    minFiles: integer('minFiles', options.minFiles ?? 5, 2),
    targetFileSizeBytes: integer('targetFileSizeBytes', options.targetFileSizeBytes ?? 128 * 1024 ** 2),
    maxRowsPerFile: integer('maxRowsPerFile', options.maxRowsPerFile ?? 100_000, 1, 100_000),
    maxRewriteBytes: integer('maxRewriteBytes', options.maxRewriteBytes ?? 1024 ** 3),
    clusterBy: keys(options.clusterBy ?? []),
    cleanup: flag('cleanup', options.cleanup),
    retentionHours: integer('retentionHours', options.retentionHours ?? 168, 168, 876_000),
    retainLast: integer('retainLast', options.retainLast ?? 2),
    analyze: flag('analyze', options.analyze),
    ...(workload && {
      workload: {
        format: workload.format,
        version: workload.version,
        scans: integer('workload.scans', workload.scans, 0),
        bytesConsidered: integer('workload.bytesConsidered', workload.bytesConsidered, 0),
        bytesSelected: integer('workload.bytesSelected', workload.bytesSelected, 0),
        columns: keys(workload.columns),
      },
    }),
  };
}

export function byteCount(total: bigint): number {
  return integer('table bytes', Number(total), 0);
}

export function suggestedKeys(format: Format, before: TableState, options: Policy, notes: string[]) {
  if (options.clusterBy.length) {
    return [...options.clusterBy];
  }
  const w = options.workload;
  if (!w) {
    return [];
  }
  if (w.format !== format || w.version !== before.version) {
    notes.push('Refresh the Optima workload for this table version.');
    return [];
  }
  if (
    w.scans < 3 ||
    w.bytesConsidered === 0 ||
    w.bytesSelected < w.bytesConsidered / 2 ||
    !w.columns.length
  ) {
    notes.push(
      'Workload clustering needs a learned key and three scans reading at least half the input bytes overall.',
    );
    return [];
  }
  notes.push(`Optima selected ${w.bytesSelected} of ${w.bytesConsidered} bytes across ${w.scans} scans.`);
  return w.columns.slice(0, 1);
}
