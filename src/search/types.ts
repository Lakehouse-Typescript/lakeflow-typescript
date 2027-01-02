export type Id = string | number | bigint;
export type Snapshot = Id;
export type Method = 'rrf' | 'qdrant-rrf' | 'relative' | 'dbsf';
export interface Hit<I extends Id = Id> {
  readonly id: I;
  readonly score: number;
}
export interface Ranking<I extends Id = Id> {
  readonly name: string;
  readonly snapshot: Snapshot;
  /** Best match first. Rank methods consume this order directly. */
  readonly hits: readonly Hit<I>[];
  readonly weight?: number;
  /** Use asc for distances in relative and distribution-based fusion. */
  readonly order?: 'asc' | 'desc';
}
export interface Contribution {
  readonly source: string;
  readonly rank: number;
  readonly score: number;
  readonly weight: number;
  readonly contribution: number;
}
export interface FusedHit<I extends Id = Id> extends Hit<I> {
  readonly matches: number;
  readonly contributions?: readonly Contribution[];
}
export interface Page<I extends Id = Id> {
  readonly snapshot: Snapshot;
  readonly hits: readonly FusedHit<I>[];
  readonly total: number;
  readonly nextOffset: number | null;
}
/** With explain enabled every hit includes its score breakdown. */
export interface ExplainedPage<I extends Id = Id> extends Page<I> {
  readonly hits: readonly Required<FusedHit<I>>[];
}
export interface PageOptions {
  readonly limit?: number;
  readonly offset?: number;
}
export interface FusionOptions<I extends Id = Id> extends PageOptions {
  readonly method?: Method;
  readonly k?: number;
  readonly snapshot?: Snapshot;
  readonly filter?: (id: I) => boolean;
  readonly minSources?: number;
  readonly minScore?: number;
  readonly explain?: boolean;
}

/** A fixed, fully ranked candidate set. Each page reads the same snapshot and visibility decisions. */
export interface PreparedResults<I extends Id = Id, P extends Page<I> = Page<I>> {
  readonly snapshot: Snapshot;
  readonly total: number;
  page(options?: PageOptions): P;
}
