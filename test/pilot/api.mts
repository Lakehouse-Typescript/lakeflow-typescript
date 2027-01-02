import {
  planSnapshotMaintenance,
  applyMaintenance,
  fromOptima,
  planMaintenance,
  type OptimaSource,
} from 'lakeflow/pilot';
declare const db: OptimaSource;
const workload = fromOptima(db, 'orders');
const plan = await planMaintenance({ format: 'delta', path: 'orders' }, { workload });
for (const action of plan.actions) {
  if (action.kind === 'vacuum') {
    action.candidates.map((c) => c.path);
  }
  if (action.kind === 'expire') {
    action.snapshotIds.map((id) => BigInt(id));
  }
}
const result = await applyMaintenance(plan, { action: 'compact' });
const applied: 'compact' = result.action;
void applied;
const changed: boolean = result.changed;
void changed;
// @ts-expect-error Select an explicit action.
await applyMaintenance(plan, {});
// @ts-expect-error Support only native table types.
await planMaintenance({ format: 'csv', path: 'orders' });
import type { RestCatalog } from 'iceberg-typescript/rest';
declare const catalog: RestCatalog;
const catalogPlan = await planMaintenance(
  { format: 'iceberg', identifier: { namespace: ['retail'], name: 'orders' } },
  { catalog },
);
await applyMaintenance(catalogPlan, { catalog, action: 'stats' });
const invalidTarget = { format: 'delta' as const, identifier: { namespace: ['retail'], name: 'orders' } };
// @ts-expect-error Delta uses local directories.
await planMaintenance(invalidTarget, { catalog });
const previews = await planSnapshotMaintenance(
  [{ identifier: { namespace: ['retail'], name: 'orders' }, snapshotId: '9007199254740993' }],
  { catalog },
);
for (const p of previews) {
  await applyMaintenance(p, { catalog, action: 'stats' });
}
