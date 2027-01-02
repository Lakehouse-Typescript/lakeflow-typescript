import type { Difference, Row } from 'lakeflow/branch';

export function rows(change: Difference): Row[] {
  switch (change.type) {
    case 'insert':
      return [change.after];
    case 'delete':
      return [change.before];
    case 'update':
      return [change.before, change.after];
  }
}

// @ts-expect-error Updates have both before and after rows.
export const incomplete: Difference = { type: 'update', before: {} };
// @ts-expect-error Insertions always start from a missing row.
export const conflicting: Difference = { type: 'insert', before: {}, after: {} };
