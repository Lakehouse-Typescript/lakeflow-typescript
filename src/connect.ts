import type { Feed } from './feed.js';
import { isUtf8 } from 'node:buffer';
import { open, readdir } from 'node:fs/promises';
import { positiveSize } from './tables.js';
import { checkName } from './graph.js';
import { join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { isDeepStrictEqual } from 'node:util';

export type Awaitable<T> = T | Promise<T>;

export interface Batch<T extends object, Cursor> {
  rows: readonly T[];
  cursor: Cursor;
  /** A bounded read stopped with more input available. */
  hasMore?: boolean;
}

/** A cursor always points immediately past the last batch committed by the pipeline. */
export interface Connector<T extends object, Cursor> {
  id: string;
  read(cursor: Cursor | undefined): Awaitable<Batch<T, Cursor>>;
  /** Identify the immutable source version represented by a committed cursor. */
  snapshot?(cursor: Cursor): string;
  /** The pipeline can stage raw commit images on disk when using a SQLite checkpoint. */
  openChanges?(cursor: Cursor | undefined, pendingEnd?: Cursor): Promise<Feed<Cursor>>;
}

/** A stable source version shared by pipeline consumers and directly read batches. */
export interface VersionedConnector<T extends object, Cursor> extends Connector<T, Cursor> {
  snapshot(cursor: Cursor): string;
}

export function fromRows<T extends object>(
  input: readonly T[] | (() => Awaitable<readonly T[]>),
): Connector<T, readonly T[]> {
  return {
    id: 'rows',
    async read(previous = []) {
      const rows = structuredClone(typeof input === 'function' ? await input() : input);
      if (!Array.isArray(rows) || !isDeepStrictEqual(previous, rows.slice(0, previous.length))) {
        throw new Error('Append-only input changed. Use a full refresh to replay it.');
      }
      return { rows: rows.slice(previous.length), cursor: rows };
    },
  };
}

export interface PartitionOptions<T extends object> {
  /** Stable identity of the input and its decoding rules. */
  id: string;
  /** Enumerate immutable partition keys in processing order. */
  list(): Awaitable<readonly string[] | AsyncIterable<string>>;
  read(key: string): Awaitable<readonly T[]>;
  /** Maximum new partitions to open per update. Defaults to one. */
  maxPartitions?: number;
}

/** Checkpoint completed partition keys alongside the committed rows. */
export function fromPartitions<T extends object>(
  options: PartitionOptions<T>,
): Connector<T, readonly string[]> {
  checkName(options.id);
  const limit = positiveSize(options.maxPartitions ?? 1);
  return {
    id: JSON.stringify(['partitions', options.id]),
    async read(cursor = []) {
      const seen = new Set(cursor);
      const rows: T[] = [];
      let opened = 0;
      const keys = await options.list();
      if (typeof keys === 'string') throw new TypeError('Expected a listing of partition keys');
      // Scan local manifests synchronously, including long prefixes of completed keys.
      const listing =
        Symbol.asyncIterator in keys
          ? { remote: keys[Symbol.asyncIterator]() }
          : { local: keys[Symbol.iterator]() };
      let exhausted = false;
      try {
        for (;;) {
          const item = listing.remote ? await listing.remote.next() : listing.local.next();
          if (item.done) {
            exhausted = true;
            return { rows, cursor: [...seen] };
          }
          const key = item.value;
          if (typeof key !== 'string' || !key.length)
            throw new TypeError('Expected a nonempty partition key');
          if (seen.has(key)) continue;
          // Look ahead just far enough to distinguish another partition from repeated keys.
          if (opened === limit) return { rows, cursor: [...seen], hasMore: true };
          const result = options.read(key);
          const batch = Array.isArray(result) ? result : await result;
          if (!Array.isArray(batch)) throw new TypeError('Expected an array of partition rows');
          // A reader may refill the same nested objects when we request the next key.
          for (const row of structuredClone(batch)) rows.push(row);
          seen.add(key);
          opened++;
        }
      } finally {
        if (!exhausted) await listing.remote?.return?.();
      }
    },
  };
}

interface PartialFile {
  name: string;
  offset: number;
  line: number;
  size: number;
  modified: number;
}

export type FileCursor = string[] | { seen: string[]; partial: PartialFile };
export interface JsonFileOptions<T> {
  batchSize: number;
  decode?: (value: unknown) => T;
}

// Byte offsets keep resume points exact for CRLF, Unicode, and a final unterminated record.
async function* lines(path: string, partial?: PartialFile) {
  const file = await open(path, 'r');
  try {
    const { size, mtimeMs: modified } = await file.stat();
    if (partial && (size !== partial.size || modified !== partial.modified)) {
      throw new Error(`Partially consumed file changed: ${partial.name}`);
    }
    let offset = partial?.offset ?? 0;
    let line = partial?.line ?? 0;
    let parts: Buffer[] = [];
    for await (const chunk of file.createReadStream({ start: offset, autoClose: false })) {
      let start = 0;
      for (let end = chunk.indexOf(10); end !== -1; end = chunk.indexOf(10, start)) {
        const piece = chunk.subarray(start, end);
        const bytes = parts.length ? Buffer.concat([...parts, piece]) : piece;
        parts = [];
        offset += bytes.length + 1;
        yield { bytes, line: ++line, offset, size, modified };
        start = end + 1;
      }
      if (start < chunk.length) parts.push(chunk.subarray(start));
    }
    if (parts.length) yield { bytes: Buffer.concat(parts), line: ++line, offset: size, size, modified };
  } finally {
    await file.close();
  }
}

function exactInteger(_key: string, value: unknown, context?: { source?: string }): unknown {
  if (typeof value !== 'number' || Number.isSafeInteger(value)) return value;
  const token = context?.source;
  return token && /^-?\d+$/.test(token) ? BigInt(token) : value;
}

class DuplicateFieldError extends SyntaxError {}

function parseRecord(text: string): unknown {
  // Only plain integers with at least 16 digits can need the original token.
  const value: unknown = /\d{16}/.test(text) ? JSON.parse(text, exactInteger) : JSON.parse(text);
  if (!text.includes(',')) return value;

  // Valid JSON has one unquoted colon per field. JSON.parse collapses duplicate
  // names (including escaped spellings), so the decoded tree would have fewer.
  let fields = 0;
  let quoted = false;
  for (let i = 0; i < text.length; i++) {
    if (text[i] === '\\') i++;
    else if (text[i] === '"') quoted = !quoted;
    else if (!quoted && text[i] === ':') fields++;
  }
  if (fields < 2) return value;
  const pending = [value];
  while (pending.length) {
    const node = pending.pop();
    if (!node || typeof node !== 'object') continue;
    const children = Array.isArray(node) ? node : Object.values(node);
    if (!Array.isArray(node)) fields -= children.length;
    for (const child of children) if (child && typeof child === 'object') pending.push(child);
  }
  if (fields) throw new DuplicateFieldError('Duplicate JSON field');
  return value;
}

/**
 * Discover immutable .jsonl and .ndjson files by name, including late arrivals.
 * Plain integers outside the safe number range reach decode as bigint.
 */
export function jsonFiles<T extends object = Record<string, unknown>>(
  directory: string,
  decode?: (value: unknown) => T,
): Connector<T, string[]>;
export function jsonFiles<T extends object = Record<string, unknown>>(
  directory: string,
  options: JsonFileOptions<T>,
): Connector<T, FileCursor>;
export function jsonFiles<T extends object>(
  directory: string,
  options?: JsonFileOptions<T> | ((value: unknown) => T),
): Connector<T, FileCursor> {
  const root = resolve(directory);
  const decode = typeof options === 'function' ? options : options?.decode;
  const limit = typeof options === 'object' ? positiveSize(options.batchSize) : Infinity;
  return {
    id: 'jsonFiles:' + root,
    async read(cursor = []) {
      const seen = new Set(Array.isArray(cursor) ? cursor : cursor.seen);
      const partial = Array.isArray(cursor) ? undefined : cursor.partial;
      const rows: T[] = [];
      const files = (await listFiles(root)).filter((name) => !seen.has(name));
      if (partial) {
        const index = files.indexOf(partial.name);
        if (index < 0) throw new Error(`Missing partially consumed file: ${partial.name}`);
        files.splice(index, 1);
        files.unshift(partial.name);
      }
      for (const [index, name] of files.entries()) {
        for await (const { bytes, line, offset, size, modified } of lines(
          join(root, name),
          partial?.name === name ? partial : undefined,
        )) {
          // A replacement character could collapse distinct CDC keys into one.
          if (!isUtf8(bytes)) throw new Error(`Invalid UTF-8 in ${name}:${line}`);
          const text = bytes.toString('utf8');
          if (!text.trim()) continue;
          try {
            const value = parseRecord(text);
            const row = decode ? structuredClone(decode(value)) : (value as T);
            if (!row || typeof row !== 'object' || Array.isArray(row)) throw new Error('Expected a record');
            rows.push(row);
          } catch (cause) {
            const reason = cause instanceof DuplicateFieldError ? cause.message : 'Invalid record';
            throw new Error(`${reason} in ${name}:${line}`, { cause });
          }
          if (rows.length === limit) {
            if (offset < size)
              return {
                rows,
                cursor: { seen: [...seen], partial: { name, line, offset, size, modified } },
                hasMore: true,
              };
            seen.add(name);
            return { rows, cursor: [...seen], hasMore: index + 1 < files.length };
          }
        }
        seen.add(name);
      }
      return { rows, cursor: [...seen] };
    },
  };
}

async function listFiles(root: string) {
  const entries = await readdir(root, { withFileTypes: true });
  return entries
    .filter((e) => e.isFile() && /\.(jsonl|ndjson)$/i.test(e.name))
    .map((e) => e.name)
    .sort();
}

/** Yield existing and newly discovered file names. A consumer controls the pace of job runs. */
export async function* fileArrivals(
  directory: string,
  { pollMs = 1000, signal }: { pollMs?: number; signal?: AbortSignal } = {},
): AsyncGenerator<string[]> {
  if (!Number.isInteger(pollMs) || pollMs < 1 || pollMs > 2147483647)
    throw new Error('Invalid poll interval');
  const root = resolve(directory);
  const seen = new Set<string>();
  while (!signal?.aborted) {
    const names = (await listFiles(root)).filter((name) => !seen.has(name));
    if (signal?.aborted) return;
    if (names.length) {
      for (const name of names) seen.add(name);
      yield names;
    }
    try {
      await delay(pollMs, undefined, { signal });
    } catch (error) {
      if (signal?.aborted) return;
      throw error;
    }
  }
}
