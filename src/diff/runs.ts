import { closeSync, mkdtempSync, openSync, readSync, rmSync, unlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setImmediate } from 'node:timers/promises';
import { deserialize, serialize } from 'node:v8';

const fanIn = 16;

interface Run {
  file: string;
  bytes: number;
  rows: number;
  pageRows: number;
  maxPageBytes: number;
}

function readBytes(fd: number, target: Buffer): boolean {
  let offset = 0;
  while (offset < target.length) {
    const count = readSync(fd, target, offset, target.length - offset, null);
    if (!count) {
      if (!offset) {
        return false;
      }
      throw new Error('Incomplete sort page');
    }
    offset += count;
  }
  return true;
}

// Pages only live inside this invocation. V8 keeps bigint, typed arrays, Maps and Dates intact.
function* pages<T>(run: Run): Generator<T> {
  const fd = openSync(run.file, 'r');
  try {
    const header = Buffer.allocUnsafe(4);
    let remainingBytes = run.bytes,
      remainingRows = run.rows;
    while (readBytes(fd, header)) {
      const length = header.readUInt32LE();
      remainingBytes -= header.length + length;
      if (!length || length > run.maxPageBytes || remainingBytes < 0) {
        throw new Error('Invalid sort page length');
      }
      const bytes = Buffer.allocUnsafe(length);
      if (!readBytes(fd, bytes)) {
        throw new Error('Missing sort page');
      }
      const page: unknown = deserialize(bytes);
      if (!Array.isArray(page) || !page.length || page.length !== Math.min(run.pageRows, remainingRows)) {
        throw new Error('Invalid sort page row count');
      }
      remainingRows -= page.length;
      yield* page as T[];
    }
    // EOF on a page boundary can still mean that entire pages went missing.
    if (remainingBytes || remainingRows) {
      throw new Error('Incomplete sort run');
    }
  } finally {
    closeSync(fd);
  }
}

function* merge<T>(runs: Run[], compare: (a: T, b: T) => number): Generator<T> {
  const sources = runs.map((run) => pages<T>(run));
  try {
    const heads = sources.map((source) => source.next());
    // Leaves are in input order. Internal nodes cache the winning run index,
    // with -1 for an empty subtree. The left side wins ties for stability.
    let base = 1;
    while (base < heads.length) {
      base *= 2;
    }
    const winners = Array<number>(2 * base).fill(-1);
    for (let i = 0; i < heads.length; i++) {
      if (!heads[i]!.done) {
        winners[base + i] = i;
      }
    }
    function update(node: number) {
      const left = winners[node * 2]!,
        right = winners[node * 2 + 1]!;
      if (left < 0) {
        winners[node] = right;
      } else if (right < 0) {
        winners[node] = left;
      } else {
        winners[node] = compare(heads[left]!.value, heads[right]!.value) <= 0 ? left : right;
      }
    }
    for (let node = base - 1; node > 0; node--) {
      update(node);
    }
    while (winners[1]! >= 0) {
      const best = winners[1]!;
      yield heads[best]!.value;
      heads[best] = sources[best]!.next();
      const leaf = base + best;
      if (heads[best]!.done) {
        winners[leaf] = -1;
      }
      for (let node = leaf >> 1; node > 0; node >>= 1) {
        update(node);
      }
    }
  } finally {
    for (const source of sources) {
      source.return(undefined);
    }
  }
}

async function writeRun<T>(
  file: string,
  input: Iterable<T>,
  pageRows: number,
  signal?: AbortSignal,
): Promise<Run> {
  const fd = openSync(file, 'wx', 0o600);
  try {
    const page: T[] = [];
    let size = 0,
      maxPageBytes = 0;
    const flush = () => {
      const bytes = serialize(page);
      const header = Buffer.allocUnsafe(4);
      header.writeUInt32LE(bytes.length);
      writeFileSync(fd, header);
      writeFileSync(fd, bytes);
      size += header.length + bytes.length;
      maxPageBytes = Math.max(maxPageBytes, bytes.length);
      page.length = 0;
    };
    let count = 0;
    for (const row of input) {
      page.push(row);
      if (page.length === pageRows) {
        flush();
      }
      if (++count % 2048 === 0) {
        await setImmediate();
        signal?.throwIfAborted();
      }
    }
    if (page.length) {
      flush();
    }
    return { file, bytes: size, rows: count, pageRows, maxPageBytes };
  } finally {
    closeSync(fd);
  }
}

function mergeGroup(runs: Run[]) {
  // A full merge frees fanIn - 1 slots. Do the partial merge first so the
  // last pass can stream directly from all fanIn readers.
  const extra = (runs.length - fanIn) % (fanIn - 1);
  const width = extra === 0 ? fanIn : extra + 1;
  // Only consecutive runs can be replaced without reordering equal keys.
  let start = 0,
    best = Infinity,
    bytes = 0;
  for (let i = 0; i < runs.length; i++) {
    bytes += runs[i]!.bytes;
    if (i >= width) {
      bytes -= runs[i - width]!.bytes;
    }
    if (i + 1 >= width && bytes < best) {
      start = i + 1 - width;
      best = bytes;
    }
  }
  return { start, width };
}

/** Sort short inputs in memory, then merge bounded groups of private files. */
export async function* sortedRuns<T>(
  source: AsyncIterable<T>,
  compare: (a: T, b: T) => number,
  runRows: number,
  directory?: string,
  signal?: AbortSignal,
): AsyncGenerator<T> {
  const pageRows = Math.max(1, Math.min(64, Math.floor(runRows / fanIn)));
  const chunk: T[] = [];
  let work: string | undefined;
  let serial = 0;
  const levels: Run[][] = [];
  function write(input: Iterable<T>) {
    work ??= mkdtempSync(join(directory ?? tmpdir(), 'lakediff-'));
    return writeRun(join(work, String(serial++)), input, pageRows, signal);
  }
  async function compact(group: Run[]) {
    const combined = await write(merge(group, compare));
    for (const run of group) {
      unlinkSync(run.file);
    }
    return combined;
  }
  async function spill() {
    let run = await write(chunk.sort(compare));
    chunk.length = 0;
    for (let level = 0; ; level++) {
      const runs = (levels[level] ??= []);
      runs.push(run);
      // Wait until even a full merge would leave at least fanIn files.
      // Promote the oldest runs so higher levels always precede lower ones.
      if (runs.length < 2 * fanIn - 1) {
        return;
      }
      run = await compact(runs.splice(0, fanIn));
    }
  }
  try {
    let count = 0;
    for await (const item of source) {
      if (chunk.length === runRows) {
        await spill();
      }
      chunk.push(item);
      if (++count % 2048 === 0) {
        await setImmediate();
        signal?.throwIfAborted();
      }
    }
    if (!work) {
      yield* chunk.sort(compare);
      return;
    }
    if (chunk.length) {
      await spill();
    }
    const runs = levels.reverse().flat();
    while (runs.length > fanIn) {
      const { start, width } = mergeGroup(runs);
      const combined = await compact(runs.slice(start, start + width));
      runs.splice(start, width, combined);
    }
    yield* merge(runs, compare);
  } finally {
    if (work) {
      rmSync(work, { recursive: true, force: true });
    }
  }
}
