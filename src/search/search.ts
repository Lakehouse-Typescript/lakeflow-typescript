import type {
  ExplainedPage,
  FusionOptions,
  Id,
  Page,
  PageOptions,
  PreparedResults,
  Ranking,
  Snapshot,
} from './types.js';
import { fuse, prepareFusion } from './fusion.js';
import { check, validateSource, candidateDepth, integer, snapshot } from './validate.js';

export interface Request {
  readonly snapshot: Snapshot;
  readonly limit: number;
  readonly signal: AbortSignal;
}
export interface Retriever<I extends Id = Id> extends Omit<Ranking<I>, 'hits' | 'snapshot'> {
  search(
    request: Request,
  ): Promise<Pick<Ranking<I>, 'hits' | 'snapshot'>> | Pick<Ranking<I>, 'hits' | 'snapshot'>;
}
export interface SearchOptions<I extends Id = Id> extends FusionOptions<I> {
  readonly snapshot: Snapshot;
  readonly candidates?: number;
  readonly signal?: AbortSignal;
}
export type PrepareSearchOptions<I extends Id = Id> = Omit<SearchOptions<I>, keyof PageOptions>;

/** Resolve independent sources concurrently. Each must confirm the requested snapshot. */
export function search<I extends Id = Id>(
  sources: readonly Retriever<I>[],
  options: SearchOptions<I> & { readonly explain: true },
): Promise<ExplainedPage<I>>;
export function search<I extends Id = Id>(
  sources: readonly Retriever<I>[],
  options: SearchOptions<I>,
): Promise<Page<I>>;
export async function search<I extends Id = Id>(
  sources: readonly Retriever<I>[],
  options: SearchOptions<I>,
): Promise<Page<I>> {
  return retrieve(sources, options, candidateDepth(options), (lists) => fuse(lists, options));
}

/** Retrieve each enabled source once and retain the complete, ordered union for paging. */
export function prepareSearch<I extends Id = Id>(
  sources: readonly Retriever<I>[],
  options: PrepareSearchOptions<I> & { readonly explain: true },
): Promise<PreparedResults<I, ExplainedPage<I>>>;
export function prepareSearch<I extends Id = Id>(
  sources: readonly Retriever<I>[],
  options: PrepareSearchOptions<I>,
): Promise<PreparedResults<I>>;
export async function prepareSearch<I extends Id = Id>(
  sources: readonly Retriever<I>[],
  options: PrepareSearchOptions<I>,
): Promise<PreparedResults<I>> {
  const depth = integer(options.candidates ?? 100, 'candidates', 1);
  return retrieve(sources, options, depth, (lists) => prepareFusion(lists, options));
}

async function retrieve<I extends Id, T>(
  sources: readonly Retriever<I>[],
  options: Pick<SearchOptions<I>, 'snapshot' | 'signal'>,
  limit: number,
  finish: (lists: readonly Ranking<I>[]) => T,
): Promise<T> {
  const token = snapshot(options.snapshot);
  const names = new Set<string>();
  for (const source of sources) {
    validateSource(source, names);
  }
  const controller = new AbortController();
  const signal = options.signal ? AbortSignal.any([options.signal, controller.signal]) : controller.signal;
  signal.throwIfAborted();
  let onAbort: () => void;
  const cancelled = new Promise<never>((_, reject) => {
    onAbort = () => reject(signal.reason);
    signal.addEventListener('abort', onAbort, { once: true });
  });
  try {
    const lists = await Promise.race([
      cancelled,
      Promise.all(
        sources.map(async (source) => {
          signal.throwIfAborted();
          if (source.weight === 0) {
            return { name: source.name, snapshot: token, hits: [], weight: 0 };
          }
          const { snapshot: version, hits } = await source.search({ snapshot: token, limit, signal });
          check(version === token, 'Snapshot mismatch in ' + source.name);
          check(Array.isArray(hits) && hits.length <= limit, 'Invalid candidate list in ' + source.name);
          return {
            name: source.name,
            snapshot: version,
            hits,
            ...(source.order ? { order: source.order } : {}),
            ...(source.weight !== undefined ? { weight: source.weight } : {}),
          };
        }),
      ),
    ]);
    signal.throwIfAborted();
    return finish(lists);
  } catch (error) {
    controller.abort(error);
    throw error;
  } finally {
    signal.removeEventListener('abort', onAbort!);
  }
}
