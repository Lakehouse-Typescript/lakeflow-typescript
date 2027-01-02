import { test } from 'node:test';
import assert from 'node:assert/strict';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { mkdtemp, readFile, readdir, rm, stat, writeFile } from 'node:fs/promises';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { DatabaseSync } from 'node:sqlite';
import {
  MemoryStore,
  openWriter,
  publishAdbcSqlite,
  publishFile,
  publishSqlite,
  readCheckpoint,
} from 'lakeflow/checkpoints';
import { SqliteStore } from 'lakeflow/checkpoints/sqlite';

async function directory(t) {
  const dir = await mkdtemp(join(tmpdir(), 'lake-publish-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return dir;
}

async function input(digest = 'data-v1', sink = 'map') {
  const batch = { id: 'one', digest, ranges: [{ partition: 0, from: 0n, to: 1n }] };
  const writer = await openWriter(new MemoryStore(), { pipeline: 'stations', source: 'eu', sinks: [sink] });
  let delivery;
  await writer.run(batch, (item) => {
    delivery = item;
    return item.token;
  });
  return delivery;
}

test('SQLite rolls back the receipt with the effect and detects changed batches after reopen', async (t) => {
  const path = join(await directory(t), 'output.db');
  const delivery = await input();
  const db = new DatabaseSync(path);
  const write = (tx) => tx.exec('INSERT INTO events VALUES (42)');
  try {
    db.exec('CREATE TABLE events (n INTEGER)');
    const failure = new Error('abort');
    await assert.rejects(
      publishSqlite(db, delivery, async (tx) => {
        write(tx);
        throw failure;
      }),
      (error) => error === failure,
    );
    assert.equal(db.prepare('SELECT count(*) AS n FROM events').get().n, 0);
    assert.deepEqual(await publishSqlite(db, delivery, write), { receipt: delivery.token, written: true });
  } finally {
    db.close();
  }
  const next = new DatabaseSync(path);
  try {
    assert.deepEqual(await publishSqlite(next, { ...delivery, epoch: 71n }, assert.fail), {
      receipt: delivery.token,
      written: false,
    });
    const changed = await input('data-v2');
    await assert.rejects(publishSqlite(next, changed, assert.fail), { code: 'CONFLICT' });
    await assert.rejects(publishSqlite(next, { ...changed, token: delivery.token }, assert.fail), {
      code: 'CONFLICT',
    });
    const other = await input('data-v2', 'alerts');
    assert.equal((await publishSqlite(next, other, write)).written, true);
    assert.equal(next.prepare('SELECT count(*) AS n FROM events').get().n, 2);
  } finally {
    next.close();
  }
});

test('SQLite reuses bound statements and rebuilds them after reopening the same handle', async (t) => {
  const db = new DatabaseSync(join(await directory(t), 'receipts.db'));
  t.after(() => db.close());
  const prepare = t.mock.method(db, 'prepare');
  const first = await input();
  const second = await input('other', 'alerts');
  await publishSqlite(db, first, () => db.exec('CREATE TABLE effects (id INTEGER)'));
  const prepared = prepare.mock.callCount();
  const add = (tx) => tx.exec('INSERT INTO effects VALUES (1)');
  await publishSqlite(db, second, add);
  assert.equal((await publishSqlite(db, first, assert.fail)).written, false);
  assert.equal(prepare.mock.callCount(), prepared);
  db.close();
  db.open();
  assert.equal((await publishSqlite(db, second, assert.fail)).written, false);
  assert.equal(db.prepare('SELECT count(*) AS n FROM effects').get().n, 1);
});

test('a cached SQLite verification checks the receipt after the callback and rolls back changes', async (t) => {
  const db = new DatabaseSync(':memory:');
  t.after(() => db.close());
  const first = await input();
  const second = await input('other', 'alerts');
  await publishSqlite(db, first, () => {});
  await assert.rejects(
    publishSqlite(db, second, (tx) => {
      tx.exec('DELETE FROM lakehouse_receipts_v1');
    }),
    { code: 'CONFLICT' },
  );
  assert.equal((await publishSqlite(db, first, assert.fail)).written, false);
  assert.equal((await publishSqlite(db, second, () => {})).written, true);
});

test('SQLite contention preserves the owner and permits a later retry', async (t) => {
  const path = join(await directory(t), 'output.db');
  const db = new DatabaseSync(path);
  const other = new DatabaseSync(path);
  const delivery = await input();
  try {
    await publishSqlite(db, delivery, async (tx) => {
      tx.exec('CREATE TABLE only_once (id INTEGER)');
      await assert.rejects(publishSqlite(other, delivery, assert.fail), /locked/);
      await assert.rejects(publishSqlite(tx, delivery, assert.fail), /within a transaction/);
      assert.equal(tx.prepare('INSERT INTO only_once VALUES (42)').run().changes, 1);
    });
    assert.equal((await publishSqlite(other, delivery, assert.fail)).written, false);
    assert.equal(other.prepare('SELECT count(*) AS n FROM only_once').get().n, 1);
  } finally {
    db.close();
    other.close();
  }
});

// Exercise the adapter's transaction boundaries with real SQLite and no optional driver dependency.
function adbcSession(t) {
  const db = new DatabaseSync(':memory:');
  t.after(() => db.close());
  db.exec('CREATE TABLE events (id INTEGER)');
  return {
    autoCommit: true,
    setAutoCommit(enabled) {
      if (!enabled && this.autoCommit) {
        db.exec('BEGIN');
      } else if (enabled && db.isTransaction) {
        db.exec('COMMIT');
      }
      this.autoCommit = enabled;
    },
    execute(sql) {
      return BigInt(db.prepare(sql).run().changes);
    },
    query(sql) {
      return { numRows: db.prepare(sql).all().length };
    },
    commit() {
      db.exec('COMMIT');
    },
    rollback() {
      db.exec('ROLLBACK');
    },
  };
}

test('an overlapping ADBC retry cannot commit the receipt before the original write', async (t) => {
  const connection = adbcSession(t);
  const delivery = await input();
  const failure = new Error('failed before inserting the event');
  const gate = Promise.withResolvers();
  const original = publishAdbcSqlite(connection, delivery, async () => {
    await gate.promise;
    throw failure;
  });
  // Both calls start while the connection still reports autocommit.
  const overlap = publishAdbcSqlite(connection, delivery, assert.fail).finally(gate.resolve);
  const [owner, retry] = await Promise.allSettled([original, overlap]);
  assert.equal(connection.query('SELECT * FROM lakehouse_receipts_v1').numRows, 0);
  assert.deepEqual([owner.status, retry.status], ['rejected', 'rejected']);
  assert.equal(owner.reason, failure);
  assert.equal(retry.reason.code, 'BUSY');
  assert.equal(connection.autoCommit, true);

  const add = (tx) => tx.execute('INSERT INTO events VALUES (42)');
  assert.deepEqual(await publishAdbcSqlite(connection, delivery, add), {
    receipt: delivery.token,
    written: true,
  });
  assert.deepEqual(await publishAdbcSqlite(connection, delivery, assert.fail), {
    receipt: delivery.token,
    written: false,
  });
  assert.equal(connection.query('SELECT * FROM events').numRows, 1);
});

test('ADBC releases a failed setup and keeps other connections independent', async (t) => {
  const connection = adbcSession(t);
  const other = adbcSession(t);
  const delivery = await input();
  const execute = connection.execute;
  connection.execute = () => {
    throw new Error('setup failed');
  };
  await assert.rejects(publishAdbcSqlite(connection, delivery, assert.fail), /setup failed/);
  connection.execute = execute;

  const add = (tx) => tx.execute('INSERT INTO events VALUES (42)');
  await publishAdbcSqlite(connection, delivery, async (tx) => {
    await assert.rejects(publishAdbcSqlite(tx, delivery, assert.fail), { code: 'BUSY' });
    assert.equal((await publishAdbcSqlite(other, delivery, add)).written, true);
    return add(tx);
  });
  assert.equal(connection.query('SELECT * FROM events').numRows, 1);
  assert.equal(other.query('SELECT * FROM events').numRows, 1);
});

test('ADBC stays busy through autocommit restoration and recovers a lost reply', async (t) => {
  const connection = adbcSession(t);
  const delivery = await input();
  const setAutoCommit = connection.setAutoCommit.bind(connection);
  connection.setAutoCommit = async (enabled) => {
    setAutoCommit(enabled);
    if (enabled) {
      connection.setAutoCommit = setAutoCommit;
      await assert.rejects(publishAdbcSqlite(connection, delivery, assert.fail), { code: 'BUSY' });
      throw new Error('lost reset reply');
    }
  };
  const add = (tx) => tx.execute('INSERT INTO events VALUES (42)');
  await assert.rejects(publishAdbcSqlite(connection, delivery, add), /lost reset reply/);
  assert.deepEqual(await publishAdbcSqlite(connection, delivery, assert.fail), {
    receipt: delivery.token,
    written: false,
  });
  assert.equal(connection.query('SELECT * FROM events').numRows, 1);
});

test('ADBC never re-enables autocommit after a failed rollback', async () => {
  const calls = [];
  const connection = {
    autoCommit: true,
    setAutoCommit(value) {
      calls.push(value);
    },
    execute() {
      return 1n;
    },
    commit: assert.fail,
    rollback() {
      throw new Error('lost connection');
    },
  };
  const delivery = await input();
  await assert.rejects(
    publishAdbcSqlite(connection, delivery, () => {
      throw new Error('cancelled');
    }),
    (error) => error instanceof AggregateError && error.errors[0].message === 'cancelled',
  );
  assert.deepEqual(calls, [false]);
  connection.autoCommit = false;
  await assert.rejects(publishAdbcSqlite(connection, delivery, assert.fail), { code: 'INVALID' });
});

test('files publish once under contention and verify every byte on retry', async (t) => {
  const dir = await directory(t);
  const path = join(dir, 'station.parquet');
  const original = await input();
  const bytes = Buffer.alloc(2 * 65536 + 1, 23);
  const results = await Promise.all(Array.from({ length: 8 }, () => publishFile(path, original, bytes)));
  assert.equal(results.filter((result) => result.written).length, 1);
  assert.ok(results.every((result) => result.receipt === original.token));
  const altered = Buffer.from(bytes);
  altered[altered.length - 1]++;
  await assert.rejects(publishFile(path, original, altered), { code: 'CONFLICT' });
  await assert.rejects(publishFile(path, original, 'different'), { code: 'CONFLICT' });
  assert.deepEqual(await readFile(path), bytes);
  assert.deepEqual(await readdir(dir), ['station.parquet']);
  await writeFile(path, altered);
  await assert.rejects(publishFile(path, original, bytes), { code: 'CONFLICT' });
});

test('two conflicting file publishers leave a single complete winner', async (t) => {
  const dir = await directory(t);
  const file = join(dir, 'station.txt');
  const original = await input();
  const values = ['station A', 'station B'];
  const results = await Promise.allSettled(values.map((value) => publishFile(file, original, value)));
  const winner = results.findIndex((result) => result.status === 'fulfilled');
  assert.ok(winner >= 0);
  assert.equal(results[1 - winner].reason.code, 'CONFLICT');
  assert.equal(await readFile(file, 'utf8'), values[winner]);
  const empty = join(dir, 'empty');
  assert.equal((await publishFile(empty, original, '')).written, true);
  assert.equal((await publishFile(empty, original, new Uint8Array())).written, false);
});

test('killing a publisher before each acknowledgement leads to one effect per sink', async (t) => {
  const dir = await directory(t);
  const worker = fileURLToPath(new URL('./publish-worker.mjs', import.meta.url));
  const run = (mode) =>
    spawnSync(process.execPath, [worker, dir, mode], { encoding: 'utf8', timeout: 15000 });
  async function progress() {
    const store = new SqliteStore(join(dir, 'positions.db'), { readOnly: true });
    try {
      return await readCheckpoint(store, 'stations');
    } finally {
      store.close();
    }
  }
  const first = run('db');
  assert.equal(first.signal, 'SIGKILL', first.stderr);
  const dbCrash = await progress();
  assert.equal(dbCrash.offsets.size, 0);
  assert.equal(dbCrash.pending.receipts.size, 0);
  const second = run('map');
  assert.equal(second.signal, 'SIGKILL', second.stderr);
  const mapCrash = await progress();
  assert.equal(mapCrash.offsets.size, 0);
  assert.deepEqual([...mapCrash.pending.receipts.keys()], ['db']);
  const archive = join(dir, 'map.bin');
  const before = await stat(archive);
  const last = run('resume');
  assert.equal(last.status, 0, last.stderr);
  assert.equal(last.stdout.trim(), 'map false');
  assert.equal((await stat(archive)).ino, before.ino);
  assert.deepEqual([...(await readFile(archive))], [2, 3, 5]);
  const complete = await progress();
  assert.equal(complete.pending, null);
  assert.equal(complete.offsets.get(0), 2n);
  assert.equal(complete.completed[0].receipts.size, 2);
  const output = new DatabaseSync(join(dir, 'output.db'), { readOnly: true });
  try {
    assert.deepEqual(
      output
        .prepare('SELECT id FROM stations')
        .all()
        .map((row) => row.id),
      ['9007199254740993'],
    );
  } finally {
    output.close();
  }
});
