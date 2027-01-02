import { setImmediate } from 'node:timers/promises';
import {
  compare,
  differing,
  keyOrder,
  keyRow,
  prepare,
  settings,
  type Prepared,
  type Settings,
} from './values.js';
import type { Difference, DiffOptions, DiffResult, Rows } from './types.js';

export class Collector<L extends object, R extends object> {
  private readonly config: Settings;
  private readonly saveSample: (sample: Difference<L, R>) => Difference<L, R>;
  private leftRows = 0;
  private rightRows = 0;
  private matched = 0;
  private leftOnly = 0;
  private rightOnly = 0;
  private changed = 0;
  private leftDuplicates = 0;
  private rightDuplicates = 0;
  private samples: Difference<L, R>[] = [];

  constructor(
    config: Settings,
    saveSample: (sample: Difference<L, R>) => Difference<L, R> = (sample) => sample,
  ) {
    this.config = config;
    this.saveSample = saveSample;
  }

  get remainingSamples() {
    return this.config.maxSamples - this.samples.length;
  }

  accept(left: Prepared<L>[], right: Prepared<R>[]) {
    this.leftRows += left.length;
    this.rightRows += right.length;
    this.leftDuplicates += Math.max(0, left.length - 1);
    this.rightDuplicates += Math.max(0, right.length - 1);
    if (left.length === 1 && right.length === 1 && left[0]!.payload === right[0]!.payload) {
      this.matched++;
      return;
    }

    // Cancel equal rows as a multiset first. Then pair unmatched rows in canonical order.
    if (left.length > 1) {
      left.sort((a, b) => compare(a.payload, b.payload));
    }
    if (right.length > 1) {
      right.sort((a, b) => compare(a.payload, b.payload));
    }
    let i = 0,
      j = 0,
      a = 0,
      b = 0;
    while (i < left.length && j < right.length) {
      const order = compare(left[i]!.payload, right[j]!.payload);
      if (order < 0) {
        left[a++] = left[i++]!;
      } else if (order > 0) {
        right[b++] = right[j++]!;
      } else {
        i++;
        j++;
        this.matched++;
      }
    }
    while (i < left.length) {
      left[a++] = left[i++]!;
    }
    while (j < right.length) {
      right[b++] = right[j++]!;
    }
    const paired = Math.min(a, b);
    this.changed += paired;
    this.leftOnly += a - paired;
    this.rightOnly += b - paired;
    const limit = Math.min(Math.max(a, b), this.remainingSamples);
    for (let k = 0; k < limit; k++) {
      let sample: Difference<L, R>;
      if (k < paired) {
        const l = left[k]!,
          r = right[k]!;
        sample = {
          kind: 'changed',
          key: keyRow(l, this.config),
          left: l.row!,
          right: r.row!,
          columns: differing(l.payload, r.payload),
        };
      } else if (k < a) {
        sample = { kind: 'leftOnly', key: keyRow(left[k]!, this.config), left: left[k]!.row! };
      } else {
        sample = { kind: 'rightOnly', key: keyRow(right[k]!, this.config), right: right[k]!.row! };
      }
      this.samples.push(this.saveSample(sample));
    }
  }

  finish(): DiffResult<L, R> {
    return {
      equal: this.changed === 0 && this.leftOnly === 0 && this.rightOnly === 0,
      leftRows: this.leftRows,
      rightRows: this.rightRows,
      matched: this.matched,
      changed: this.changed,
      leftOnly: this.leftOnly,
      rightOnly: this.rightOnly,
      leftDuplicates: this.leftDuplicates,
      rightDuplicates: this.rightDuplicates,
      samples: this.samples,
    };
  }
}

function sorted<T extends object>(rows: Iterable<T>, config: Settings) {
  const copy = !Array.isArray(rows);
  const input = Array.from(rows, (row) => {
    config.signal?.throwIfAborted();
    return prepare(row, config, copy);
  });
  config.signal?.throwIfAborted();
  return input.sort((a, b) => keyOrder(a.parts, b.parts));
}

function endOfGroup(rows: Prepared<object>[], index: number): number {
  let end = index + 1;
  while (end < rows.length && keyOrder(rows[index]!.parts, rows[end]!.parts) === 0) {
    end++;
  }
  return end;
}

/** Compare two unordered collections without mutating either input. */
export function diffRows<L extends object, R extends object>(
  left: Iterable<L>,
  right: Iterable<R>,
  options: DiffOptions,
): DiffResult<L, R> {
  const config = settings(options);
  const a = sorted(left, config),
    b = sorted(right, config);
  const result = new Collector<L, R>(config);
  let i = 0,
    j = 0;
  while (i < a.length || j < b.length) {
    const order = i === a.length ? 1 : j === b.length ? -1 : keyOrder(a[i]!.parts, b[j]!.parts);
    const l = order <= 0 ? endOfGroup(a, i) : i,
      r = order >= 0 ? endOfGroup(b, j) : j;
    result.accept(a.slice(i, l), b.slice(j, r));
    i = l;
    j = r;
  }
  return result.finish();
}

async function* groups<T extends object>(
  rows: Rows<T>,
  config: Settings,
  side: string,
  result: { readonly remainingSamples: number },
): AsyncGenerator<Prepared<T>[]> {
  let group: Prepared<T>[] = [];
  let index = 0;
  const copy = !Array.isArray(rows);
  for await (const row of rows) {
    config.signal?.throwIfAborted();
    const prepared = prepare(row, config, copy, result.remainingSamples > 0);
    if (group.length) {
      const order = keyOrder(group[0]!.parts, prepared.parts);
      if (order > 0) {
        throw new RangeError(side + ' input out of order at row ' + index);
      }
      if (order < 0) {
        yield group;
        group = [];
      }
    }
    if (group.length >= config.maxGroupRows) {
      throw new RangeError(side + ' input exceeds maxGroupRows at row ' + index);
    }
    group.push(prepared);
    index++;
    // Ready iterators can otherwise starve timers for an entire scan, even inside one key.
    if (index % 2048 === 0) {
      await setImmediate();
      config.signal?.throwIfAborted();
    }
  }
  if (group.length) {
    yield group;
  }
}

/** Merge ascending key runs. Retain one duplicate group and one lookahead row from each input. */
export async function diffSorted<L extends object, R extends object>(
  left: Rows<L>,
  right: Rows<R>,
  options: DiffOptions,
): Promise<DiffResult<L, R>> {
  const config = settings(options);
  const stop = new AbortController();
  config.signal = config.signal ? AbortSignal.any([config.signal, stop.signal]) : stop.signal;
  const result = new Collector<L, R>(config);
  const a = groups(left, config, 'Left', result),
    b = groups(right, config, 'Right', result);
  try {
    let [x, y] = await Promise.all([a.next(), b.next()]);
    while (!x.done || !y.done) {
      config.signal?.throwIfAborted();
      const l = x.done ? [] : x.value,
        r = y.done ? [] : y.value;
      const order = x.done ? 1 : y.done ? -1 : keyOrder(l[0]!.parts, r[0]!.parts);
      result.accept(order <= 0 ? l : [], order >= 0 ? r : []);
      if (order <= 0) {
        x = await a.next();
      }
      if (order >= 0) {
        y = await b.next();
      }
    }
    config.signal?.throwIfAborted();
    return result.finish();
  } catch (error) {
    // A generator's return() queues behind a pending next(). Stop the peer's
    // first group too, and preserve the original error if closing a cursor fails.
    stop.abort(error);
    await Promise.allSettled([a.return(undefined), b.return(undefined)]);
    throw error;
  }
}
