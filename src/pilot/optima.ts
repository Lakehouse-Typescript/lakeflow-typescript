import type { Format, Workload } from './model.js';

/** Structural subset of Optima. Sessions remain owned by the caller. */
export interface OptimaSource {
  tables(): readonly {
    name: string;
    columns: readonly string[];
    source?: { format: Format; version: string };
    structures: readonly { expression: string; uses: number }[];
  }[];
  history(): readonly {
    scans: readonly {
      table: string;
      source?: { format: Format; version: string; bytes: number; bytesSelected: number };
    }[];
  }[];
}

/** Use only profiles that refer to the current native source version. */
export function fromOptima(db: OptimaSource, name: string): Workload {
  const table = db.tables().find((t) => t.name === name);
  if (!table?.source) {
    throw new Error(`Register ${name} as a native Iceberg or Delta table in Optima`);
  }
  const { format, version } = table.source;
  const scans = db
    .history()
    .flatMap((profile) => profile.scans)
    .filter((s) => s.table === name && s.source?.format === format && s.source.version === version);
  const columns = table.structures
    .filter((s) => table.columns.includes(s.expression))
    .sort((a, b) => b.uses - a.uses || a.expression.localeCompare(b.expression))
    .map((s) => s.expression);
  return {
    format,
    version,
    scans: scans.length,
    bytesConsidered: scans.reduce((sum, scan) => sum + scan.source!.bytes, 0),
    bytesSelected: scans.reduce((sum, scan) => sum + scan.source!.bytesSelected, 0),
    columns: [...new Set(columns)].slice(0, 4),
  };
}
