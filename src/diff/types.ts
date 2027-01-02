export type Row = Readonly<Record<string, unknown>>;
export type Rows<T extends object> = Iterable<T> | AsyncIterable<T>;

export interface DecimalRule {
  readonly kind: 'decimal';
  /** Bigints hold unscaled Arrow coefficients. Strings hold decimal text. */
  readonly scale: number;
  readonly precision?: number;
}

export type FieldRule = 'integer' | DecimalRule;

/** Supply a row type to check key, projection and normalization column names. */
export interface DiffOptions<T extends object = Row> {
  readonly keys: readonly Extract<keyof T, string>[];
  /** Compare selected columns. By default compare all own enumerable fields. */
  readonly columns?: readonly Extract<keyof T, string>[];
  /** Normalize only named fields. The default preserves type distinctions. */
  readonly schema?: string extends keyof T
    ? Readonly<Record<string, FieldRule>>
    : Readonly<Partial<Record<Extract<keyof T, string>, FieldRule>>>;
  /** Typed floating-point inputs can preserve infinities, NaN and signed zero. */
  readonly numericMode?: 'exact' | 'float64';
  readonly maxSamples?: number;
  /** Per-key, per-side row limit for sorted streaming. Default 65536. */
  readonly maxGroupRows?: number;
  readonly nulls?: 'first' | 'last';
  readonly signal?: AbortSignal;
}

export interface UnorderedDiffOptions<T extends object = Row> extends DiffOptions<T> {
  /** Maximum rows per sorted run, across both sides. Default 8192. */
  readonly runRows?: number;
  /** Parent directory for private, short-lived sort files. Defaults to the OS temp directory. */
  readonly temporaryDirectory?: string;
}

export type Difference<L extends object = Row, R extends object = Row> =
  | { readonly kind: 'leftOnly'; readonly key: Row; readonly left: L }
  | { readonly kind: 'rightOnly'; readonly key: Row; readonly right: R }
  | {
      readonly kind: 'changed';
      readonly key: Row;
      readonly left: L;
      readonly right: R;
      readonly columns: readonly string[];
    };

export interface DiffResult<L extends object = Row, R extends object = Row> {
  readonly equal: boolean;
  readonly leftRows: number;
  readonly rightRows: number;
  /** Identical pairs, including repeated identical rows. */
  readonly matched: number;
  readonly changed: number;
  readonly leftOnly: number;
  readonly rightOnly: number;
  /** Extra rows sharing keys, including exact duplicates. */
  readonly leftDuplicates: number;
  readonly rightDuplicates: number;
  readonly samples: readonly Difference<L, R>[];
}
