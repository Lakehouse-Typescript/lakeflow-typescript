import type {
  Contribution,
  ExplainedPage,
  FusedHit,
  FusionOptions,
  Hit,
  Id,
  Method,
  Page,
  PageOptions,
  PreparedResults,
  Ranking,
} from './types.js';
import { check, validateSource, visible, identity, integer, snapshot, window } from './validate.js';

type Entry<I extends Id> = { id: I; score: number; matches: number; contributions?: Contribution[] };
function order(a: FusedHit, b: FusedHit) {
  if (a.score !== b.score) {
    return a.score > b.score ? -1 : 1;
  }
  if (typeof a.id === 'string' && typeof b.id !== 'string') {
    return 1;
  }
  if (typeof b.id === 'string' && typeof a.id !== 'string') {
    return -1;
  }
  return a.id < b.id ? -1 : a.id > b.id ? 1 : 0;
}

/** Keep the least competitive retained item at the root of a bounded heap. */
function retain<I extends Id>(heap: FusedHit<I>[], item: FusedHit<I>, size: number) {
  if (size === 0) {
    return;
  }
  if (heap.length < size) {
    let i = heap.length;
    heap.push(item);
    while (i > 0) {
      const parent = (i - 1) >>> 1;
      if (order(item, heap[parent]!) <= 0) {
        break;
      }
      heap[i] = heap[parent]!;
      i = parent;
    }
    heap[i] = item;
    return;
  }
  if (order(item, heap[0]!) >= 0) {
    return;
  }
  let i = 0;
  while (i * 2 + 1 < size) {
    let child = i * 2 + 1;
    if (child + 1 < size && order(heap[child + 1]!, heap[child]!) > 0) {
      child++;
    }
    if (order(heap[child]!, item) <= 0) {
      break;
    }
    heap[i] = heap[child]!;
    i = child;
  }
  heap[i] = item;
}

// A preliminary range transform keeps both moment estimates and opposite-sign
// extremes in range. Distribution scores are invariant under this rescaling.
function scoring(method: Method, k: number, hits: readonly Hit[], weight: number, distance: boolean) {
  if (method === 'rrf') {
    return (_score: number, rank: number) => weight / (k + rank);
  }
  if (method === 'qdrant-rrf') {
    return (_score: number, rank: number) => 1 / (rank / weight + (k - 1));
  }
  let low = Infinity,
    high = -Infinity;
  for (const { score } of hits) {
    low = Math.min(low, score);
    high = Math.max(high, score);
  }
  if (high === low) {
    return () => weight * (method === 'relative' ? 1 : 0.5);
  }
  const scale = Number.isFinite(high - low) ? 1 : 0.5;
  const min = scale * low,
    max = scale * high,
    range = max - min;
  const relative = (value: number) =>
    distance ? (max - value * scale) / range : (value * scale - min) / range;
  if (method === 'relative') {
    return (value: number) => weight * relative(value);
  }
  let count = 0,
    mean = 0,
    m2 = 0;
  for (const hit of hits) {
    const x = relative(hit.score),
      delta = x - mean;
    mean += delta / ++count;
    m2 += delta * (x - mean);
  }
  const width = 6 * Math.sqrt(m2 / (count - 1));
  return (value: number) => weight * (0.5 + (relative(value) - mean) / width);
}

export type RankingOptions<I extends Id = Id> = Omit<FusionOptions<I>, keyof PageOptions>;

function rank<I extends Id>(
  rankings: readonly Ranking<I>[],
  options: RankingOptions<I>,
  depth?: number,
): Omit<Page<I>, 'nextOffset'> {
  check(Array.isArray(rankings) && rankings.length > 0, 'Provide at least one ranking');
  const { method = 'rrf', minSources = 1, explain = false } = options;
  check(['rrf', 'relative', 'dbsf', 'qdrant-rrf'].includes(method), 'Unknown fusion method');
  check(options.k === undefined || method === 'rrf' || method === 'qdrant-rrf', 'k applies to rank fusion');
  const k = integer(options.k ?? (method === 'qdrant-rrf' ? 2 : 60), 'k', method === 'qdrant-rrf' ? 1 : 0);
  const token = snapshot(options.snapshot ?? rankings[0]!.snapshot);
  integer(minSources, 'minSources', 1);
  check(
    options.minScore === undefined || Number.isFinite(options.minScore),
    'Expected a finite score threshold',
  );
  const names = new Set<string>();
  for (const r of rankings) {
    validateSource(r, names);
    check(snapshot(r.snapshot) === token, 'Snapshot mismatch in ' + r.name);
    check(Array.isArray(r.hits), 'Expected ranked hits in ' + r.name);
  }
  const results = new Map<bigint | string, Entry<I>>();
  const eligibility = new Map<bigint | string, boolean>();
  for (const ranking of rankings) {
    const { name, weight = 1 } = ranking;
    if (weight === 0) {
      continue;
    }
    const seen = new Set<bigint | string>();
    const filtered: Hit<I>[] | undefined = options.filter ? [] : undefined;
    for (const hit of ranking.hits) {
      const key = identity(hit.id);
      check(!seen.has(key), 'Duplicate ID in ' + name);
      seen.add(key);
      check(Number.isFinite(hit.score), 'Expected finite scores in ' + name);
      if (options.filter) {
        if (!eligibility.has(key)) {
          eligibility.set(key, visible(options.filter, hit.id));
        }
        if (!eligibility.get(key)) {
          continue;
        }
      }
      filtered?.push(hit);
    }
    const hits = filtered ?? ranking.hits;
    if (hits.length === 0) {
      continue;
    }
    const scoreOf = scoring(method, k, hits, weight, ranking.order === 'asc');
    for (let i = 0; i < hits.length; i++) {
      const { id, score } = hits[i]!,
        key = identity(id),
        rank = i + 1;
      const contribution = scoreOf(score, rank);
      let result = results.get(key);
      if (!result) {
        result = { id, score: 0, matches: 0 };
        if (explain) {
          result.contributions = [];
        }
        results.set(key, result);
      }
      result.score += contribution;
      if (!Number.isFinite(result.score)) {
        throw new RangeError('Combined score exceeds numeric range');
      }
      result.matches++;
      result.contributions?.push({ source: name, score, rank, weight, contribution });
    }
  }
  let total = 0;
  const hits: FusedHit<I>[] = [];
  const full = depth === undefined || depth >= results.size / 2;
  for (const hit of results.values()) {
    if (hit.matches < minSources || hit.score < (options.minScore ?? -Infinity)) {
      continue;
    }
    total++;
    if (depth === 0) {
      continue;
    }
    if (full) {
      hits.push(hit);
    } else {
      retain(hits, hit, depth);
    }
  }
  hits.sort(order);
  return { snapshot: token, total, hits };
}

function pageOf<I extends Id>(
  { snapshot, total, hits }: Omit<Page<I>, 'nextOffset'>,
  { offset, limit, end }: ReturnType<typeof window>,
): Page<I> {
  return {
    snapshot,
    total,
    hits: hits.slice(offset, end),
    nextOffset: limit && end < total ? end : null,
  };
}

export function fuse<I extends Id = Id>(
  rankings: readonly Ranking<I>[],
  options: FusionOptions<I> & { readonly explain: true },
): ExplainedPage<I>;
export function fuse<I extends Id = Id>(rankings: readonly Ranking<I>[], options?: FusionOptions<I>): Page<I>;
export function fuse<I extends Id = Id>(
  rankings: readonly Ranking<I>[],
  options: FusionOptions<I> = {},
): Page<I> {
  const range = window(options);
  return pageOf(rank(rankings, options, range.limit ? range.end : 0), range);
}

/** Fuse and sort once for repeated pages. Keep only the finished hits and their explanations. */
export function prepareFusion<I extends Id = Id>(
  rankings: readonly Ranking<I>[],
  options: RankingOptions<I> & { readonly explain: true },
): PreparedResults<I, ExplainedPage<I>>;
export function prepareFusion<I extends Id = Id>(
  rankings: readonly Ranking<I>[],
  options?: RankingOptions<I>,
): PreparedResults<I>;
export function prepareFusion<I extends Id = Id>(
  rankings: readonly Ranking<I>[],
  options: RankingOptions<I> = {},
): PreparedResults<I> {
  const result = rank(rankings, options);
  for (const hit of result.hits) {
    if (hit.contributions) {
      for (const detail of hit.contributions) {
        Object.freeze(detail);
      }
      Object.freeze(hit.contributions);
    }
    Object.freeze(hit);
  }
  return Object.freeze({
    snapshot: result.snapshot,
    total: result.total,
    page: (options: PageOptions = {}) => pageOf(result, window(options)),
  });
}
