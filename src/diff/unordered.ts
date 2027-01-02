import { setImmediate } from 'node:timers/promises';
import { Collector } from './diff.js';
import { sortedRuns } from './runs.js';
import { keyOrder, prepare, settings, snapshot, type Prepared, type Settings } from './values.js';
import type { DiffResult, Rows, UnorderedDiffOptions } from './types.js';

type Entry<L extends object, R extends object> =
  { side: 'left'; data: Prepared<L> } | { side: 'right'; data: Prepared<R> };

async function* inputs<L extends object, R extends object>(
  left: Rows<L>,
  right: Rows<R>,
  config: Settings,
): AsyncGenerator<Entry<L, R>> {
  for await (const row of left) {
    config.signal?.throwIfAborted();
    yield { side: 'left', data: prepare(row, config, true) };
  }
  config.signal?.throwIfAborted();
  for await (const row of right) {
    config.signal?.throwIfAborted();
    yield { side: 'right', data: prepare(row, config, true) };
  }
  config.signal?.throwIfAborted();
}

export function unorderedSettings(options: UnorderedDiffOptions) {
  const config = settings(options);
  const { runRows = 8192, temporaryDirectory } = options;
  if (!Number.isSafeInteger(runRows) || runRows < 1) {
    throw new RangeError('Expected positive runRows');
  }
  return { config, runRows, temporaryDirectory };
}

/** Compare unordered scans. Large inputs use a stable external merge with bounded fan-in. */
export async function diffUnordered<L extends object, R extends object>(
  left: Rows<L>,
  right: Rows<R>,
  options: UnorderedDiffOptions,
): Promise<DiffResult<L, R>> {
  const { config, runRows, temporaryDirectory } = unorderedSettings(options);
  const ordered = sortedRuns(
    inputs(left, right, config),
    (a, b) => keyOrder(a.data.parts, b.data.parts),
    runRows,
    temporaryDirectory,
    config.signal,
  );
  // V8 can return views into a whole spill page. Detach just the retained
  // samples, keeping shared references between each key and its original row.
  const result = new Collector<L, R>(config, snapshot);
  let a: Prepared<L>[] = [],
    b: Prepared<R>[] = [];
  let count = 0;
  for await (const entry of ordered) {
    if (++count % 2048 === 0) {
      await setImmediate();
    }
    config.signal?.throwIfAborted();
    const previous = a[0] ?? b[0];
    if (previous && keyOrder(previous.parts, entry.data.parts)) {
      result.accept(a, b);
      a = [];
      b = [];
    }
    const size = entry.side === 'left' ? a.length : b.length;
    if (size >= config.maxGroupRows) {
      throw new RangeError(entry.side + ' input exceeds maxGroupRows');
    }
    if (entry.side === 'left') {
      a.push(entry.data);
    } else {
      b.push(entry.data);
    }
  }
  config.signal?.throwIfAborted();
  result.accept(a, b);
  return result.finish();
}
