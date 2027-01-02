export * from './types.js';
export { buildLanceIndex, type LanceIndex, type LanceIndexOptions } from './lance.js';
export { fuse, prepareFusion, type RankingOptions } from './fusion.js';
export {
  search,
  prepareSearch,
  type Request,
  type Retriever,
  type SearchOptions,
  type PrepareSearchOptions,
} from './search.js';
import type { SyncOptions, SyncedIndex, SearchChange } from './sync.js';
import type { Id } from './types.js';
export type { SyncOptions, SyncedIndex, ChangeSource, SearchChange } from './sync.js';

/** Apply one complete change-feed batch and open the resulting immutable local index. */
export async function sync<Row extends SearchChange, Cursor, I extends Id = Id>(
  options: SyncOptions<Row, Cursor, I>,
): Promise<SyncedIndex<I>> {
  const { syncIndex } = await import('./sync.js');
  return syncIndex(options);
}
