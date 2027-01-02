export { diffUnordered } from './unordered.js';
export { diffRows, diffSorted } from './diff.js';
export {
  rowsFromBatches,
  type BatchColumn,
  type BatchInput,
  type BatchSchema,
  type BatchSeries,
  type RecordBatchLike,
} from './arrow.js';
export type {
  Row,
  Rows,
  DiffOptions,
  UnorderedDiffOptions,
  DiffResult,
  Difference,
  FieldRule,
  DecimalRule,
} from './types.js';
