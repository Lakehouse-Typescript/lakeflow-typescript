import { DatabaseSync, type StatementSync } from 'node:sqlite';
import { deserialize, serialize } from 'node:v8';
import { BranchError, type Row } from './model.js';
import { packVariants, unpackVariants } from './variant.js';

type Side = 'base' | 'staged' | 'main';
type Rows = Iterable<Row> | AsyncIterable<Row>;
export interface Inputs {
  base: Rows;
  staged: Rows;
  current?: Rows;
  sharedBase?: boolean;
  /** Full previews retain the common files in their position on main. */
  baseOrder?: 'first' | 'last';
  mainExtendsBase?: boolean;
}

type Entry = [string, Row | undefined, Row | undefined];
const sides = ['base', 'staged', 'main'] as const;

function duplicate(): never {
  throw new BranchError('INVALID', 'Choose keys unique in each snapshot');
}

// The common case is a flat record. Keep its scalars in SQLite text to
// avoid allocating a native serialization buffer per input row. Nested and
// binary records use the same lossless representation as the journal.
function pack(row: Row): string | Uint8Array {
  const values: unknown[] = [];
  for (const key of Object.keys(row)) {
    const value = row[key];
    if (typeof value === 'bigint') {
      values.push(key, [String(value)]);
    } else if (
      value === null ||
      typeof value === 'string' ||
      typeof value === 'boolean' ||
      (typeof value === 'number' && Number.isFinite(value) && !Object.is(value, -0))
    ) {
      values.push(key, value);
    } else {
      return serialize(row);
    }
  }
  return JSON.stringify(values);
}

function unpack(body: unknown): Row {
  if (typeof body !== 'string') {
    return deserialize(body as Uint8Array);
  }
  const values: unknown[] = JSON.parse(body);
  const row: Row = {};
  for (let i = 0; i < values.length; i += 2) {
    const key = String(values[i]);
    const item = values[i + 1];
    const value = Array.isArray(item) ? BigInt(item[0]) : item;
    if (key === '__proto__') {
      Object.defineProperty(row, key, { value, enumerable: true, configurable: true, writable: true });
    } else {
      row[key] = value;
    }
  }
  return row;
}

// Rows keep their scan order in both stores. An unnamed SQLite database is
// private to the operation and its temporary file is removed on close.
export class Comparison {
  readonly #memory = {
    base: new Map<string, Row>(),
    staged: new Map<string, Row>(),
    main: new Map<string, Row>(),
  };
  #db?: DatabaseSync;
  #insert = new Map<Side, StatementSync>();
  #lookup?: StatementSync;
  #hasBase?: StatementSync;
  #replace?: StatementSync;
  #remove?: StatementSync;
  #count = 0;
  #mainSize = 0;
  #baseOrder: Inputs['baseOrder'];
  #unchanged = false;
  #tagged = false;

  constructor(
    readonly limit: number,
    readonly sharedBase: boolean,
  ) {}

  close() {
    this.#db?.close();
  }

  #protect(row: Row) {
    const body = packVariants(row);
    if (body !== row) {
      this.#tagged = true;
    }
    return body;
  }

  #spill() {
    const db = (this.#db = new DatabaseSync(''));
    db.exec('PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF; PRAGMA cache_size=-4096; BEGIN');
    for (const side of sides) {
      db.exec(`CREATE TABLE ${side} (k TEXT UNIQUE, body BLOB NOT NULL)`);
      const insert = db.prepare(`INSERT OR IGNORE INTO ${side} VALUES (?,?)`);
      this.#insert.set(side, insert);
      for (const [key, row] of this.#memory[side]) {
        insert.run(key, pack(this.#unchanged ? this.#protect(row) : row));
      }
      this.#memory[side].clear();
    }
    this.#hasBase = db.prepare('SELECT 1 FROM base WHERE k=?');
    this.#lookup = db.prepare('SELECT body FROM main WHERE k=?');
    this.#replace = db.prepare('UPDATE main SET body=? WHERE k=?');
    this.#remove = db.prepare('DELETE FROM main WHERE k=?');
  }

  #add(side: Side, key: string, row: Row) {
    if (this.#db) {
      if (!this.#insert.get(side)!.run(key, pack(row)).changes) {
        duplicate();
      }
    } else {
      const index = this.#memory[side];
      if (index.has(key)) {
        duplicate();
      }
      index.set(key, row);
    }
  }

  async load(
    { base, staged, current: main, mainExtendsBase, baseOrder }: Inputs,
    keyOf: (row: Row) => string,
  ) {
    this.#baseOrder = baseOrder;
    // Identical scan handles have already proven the two snapshots equal.
    // Keep their rows once, still checking every key and any appended tail.
    this.#unchanged = staged === base && !this.sharedBase;
    const reuseBase = this.#unchanged && (main === base || mainExtendsBase);
    if (reuseBase) {
      this.#baseOrder = 'first';
    }
    const keysOnly = {};
    for (const side of sides) {
      const input = { base, staged, main }[side];
      if (!input) {
        continue;
      }
      if (this.#unchanged && side !== 'base' && input === base) {
        continue;
      }
      if (side !== 'base' && (input === base || (side === 'main' && mainExtendsBase && !reuseBase))) {
        if (this.#db) {
          this.#db.exec(`INSERT INTO ${side} SELECT * FROM base ORDER BY rowid`);
        } else {
          this.#memory[side] = new Map(this.#memory.base);
        }
        if (input === base) {
          continue;
        }
      }
      for await (const row of input) {
        if (!this.#db && this.#count++ >= this.limit) {
          this.#spill();
        }
        const key = keyOf(row);
        if (
          (this.sharedBase || reuseBase) &&
          side !== 'base' &&
          (this.#hasBase ? this.#hasBase.get(key) : this.#memory.base.has(key))
        ) {
          duplicate();
        }
        const skipBody = (this.sharedBase || this.#unchanged) && !this.#baseOrder && side === 'base';
        // Unchanged rows need neither equality checks nor serialization until
        // a spill. Keeping them as-is also preserves their native value types.
        const body = skipBody ? keysOnly : this.#unchanged && !this.#db ? row : this.#protect(row);
        this.#add(side, key, body);
      }
    }
    this.#mainSize = this.#db
      ? Number(this.#db.prepare('SELECT count(*) AS n FROM main').get()!.n)
      : this.#memory.main.size;
  }

  *pairs(): Generator<Entry> {
    if (this.#unchanged) {
      return;
    }
    if (this.#db) {
      // Equal encodings let SQLite skip unchanged rows. Different encodings
      // still get the full value comparison (for example, reordered fields).
      if (!this.sharedBase) {
        for (const { k, a, b } of this.#db
          .prepare(
            `SELECT base.k, base.body AS a, staged.body AS b
        FROM base LEFT JOIN staged ON base.k=staged.k
        WHERE base.body IS NOT staged.body ORDER BY base.rowid`,
          )
          .iterate()) {
          yield [String(k), unpack(a), b === null ? undefined : unpack(b)];
        }
      }
      for (const { k, body } of this.#db
        .prepare(
          `SELECT staged.k, staged.body FROM staged
          WHERE NOT EXISTS (SELECT 1 FROM base WHERE base.k=staged.k) ORDER BY staged.rowid`,
        )
        .iterate()) {
        yield [String(k), undefined, unpack(body)];
      }
    } else {
      const { base, staged } = this.#memory;
      if (!this.sharedBase) {
        for (const [key, row] of base) yield [key, row, staged.get(key)];
      }
      for (const [key, row] of staged) {
        if (!base.has(key)) yield [key, undefined, row];
      }
    }
  }

  live(key: string): Row | undefined {
    if (!this.#db) {
      return this.#memory.main.get(key);
    }
    const result = this.#lookup!.get(key);
    return result && unpack(result.body);
  }

  // Internal comparisons use the tagged form so an ordinary object with
  // identical fields remains distinct from a typed Variant scalar.
  value(row: Row): Row {
    return this.#tagged ? unpackVariants(row) : row;
  }

  apply(key: string, before: Row | undefined, after: Row | undefined) {
    if (!before && after) {
      this.#add('main', key, after);
    } else if (this.#db) {
      if (after) {
        this.#replace!.run(pack(after), key);
      } else {
        this.#remove!.run(key);
      }
    } else if (after) {
      this.#memory.main.set(key, after);
    } else {
      this.#memory.main.delete(key);
    }
  }

  // Release all comparison keys before the writer allocates its own buffers.
  // SQLite results stream directly into the native writers.
  takeRows(insertsOnly: boolean): Iterable<Row> {
    if (this.#db) {
      return this.rows(insertsOnly);
    }
    const rows = [...this.rows(insertsOnly)];
    for (const side of sides) {
      this.#memory[side].clear();
    }
    return rows;
  }

  *#stored(side: 'base' | 'main', skip = 0): Generator<Row> {
    if (this.#db) {
      const query = this.#db.prepare(`SELECT body FROM ${side} WHERE rowid > ? ORDER BY rowid`);
      for (const { body } of query.iterate(skip)) {
        yield this.value(unpack(body));
      }
    } else {
      for (const row of this.#memory[side].values()) {
        if (skip-- <= 0) yield this.value(row);
      }
    }
  }

  *rows(insertsOnly = false): Generator<Row> {
    if (insertsOnly) {
      yield* this.#stored('main', this.#mainSize);
      return;
    }
    // Reconciled inserts follow all main rows. Some Iceberg writers prepend
    // new files to the scan, so the shared base can follow the main additions.
    let at = this.#baseOrder === 'last' ? this.#mainSize : 0;
    if (this.#baseOrder === undefined) {
      yield* this.#stored('main');
      return;
    }
    for (const row of this.#stored('main')) {
      if (at-- === 0) {
        yield* this.#stored('base');
      }
      yield row;
    }
    if (at === 0) {
      yield* this.#stored('base');
    }
  }
}
