import { test } from 'node:test';
import assert from 'node:assert/strict';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { tmpdir } from 'node:os';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { spawnSync } from 'node:child_process';
import { DatabaseSync } from 'node:sqlite';
import { fingerprint, openWriter, readCheckpoint } from 'lakeflow/checkpoints';
import { SqliteStore } from 'lakeflow/checkpoints/sqlite';

const worker = fileURLToPath(new URL('./worker.mjs', import.meta.url));
const cli = fileURLToPath(new URL('../../dist/cli.js', import.meta.url));
const run = (...args) => spawnSync(process.execPath, args, { encoding: 'utf8', timeout: 15_000 });

test('a saved v1 ledger resumes in place and keeps its original receipts', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'checkpoint-v1-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const path = join(dir, 'positions.sqlite');
  const fixture = new URL('./fixtures/checkpoint-v1.json', import.meta.url);
  const row = JSON.parse(await readFile(fixture, 'utf8'));
  const original = new DatabaseSync(path);
  try {
    original.exec(row.sql);
    original
      .prepare('INSERT INTO lakehouse_checkpoints_v1 VALUES (?, ?, ?)')
      .run(row.pipeline, row.version, row.value);
  } finally {
    original.close();
  }
  const store = new SqliteStore(path);
  try {
    const writer = await openWriter(store, {
      pipeline: row.pipeline,
      source: 'input',
      sinks: ['sql', 'map'],
    });
    assert.equal(writer.epoch, 2n);
    const retry = await writer.run(
      {
        id: 'first',
        digest: fingerprint('first'),
        ranges: [{ partition: 0, from: 0n, to: 3n }],
      },
      () => assert.fail('already delivered'),
    );
    assert.equal(retry.replayed, true);
    assert.deepEqual(
      [...retry.receipts],
      [
        ['sql', 'sql'],
        ['map', 'map'],
      ],
    );
    const next = await writer.run(
      {
        id: 'second',
        digest: fingerprint('second'),
        ranges: [{ partition: 0, from: 3n, to: 4n }],
      },
      ({ sink }) => sink + '/second',
    );
    assert.equal(next.offsets.get(0), 4n);
  } finally {
    store.close();
  }
  const inspect = run(cli, 'checkpoints', 'inspect', path, row.pipeline);
  assert.equal(inspect.status, 0, inspect.stderr);
  assert.deepEqual(
    JSON.parse(inspect.stdout).completed.map((entry) => entry.id),
    ['first', 'second'],
  );
});

test('a process killed after the second effect resumes only its unconfirmed sink', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'checkpoint-process-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const path = join(dir, 'positions.sqlite');
  const crash = run(worker, dir, 'kill');
  assert.equal(crash.signal, 'SIGKILL', crash.stderr);
  const inspect = run(cli, 'checkpoints', 'inspect', path, 'orders');
  assert.equal(inspect.status, 0, inspect.stderr);
  const partial = JSON.parse(inspect.stdout);
  assert.deepEqual(partial.offsets, {});
  assert.equal(partial.epoch, '1');
  assert.equal(partial.state, null);
  assert.deepEqual(partial.pending.receipts, { stock: 'stock/receipt' });
  assert.equal(partial.pending.ranges[0].to, '3');
  assert.equal(partial.pending.state.bytes, 1);
  const retry = run(worker, dir, 'retry');
  assert.equal(retry.status, 0, retry.stderr);
  const exact = run(worker, dir, 'repeat');
  assert.equal(exact.status, 0, exact.stderr);
  const store = new SqliteStore(path, { readOnly: true });
  const db = new DatabaseSync(join(dir, 'effects.sqlite'), { readOnly: true });
  try {
    const after = await readCheckpoint(store, 'orders');
    assert.equal(after.epoch, 3n);
    assert.deepEqual(after.offsets, new Map([[0, 3n]]));
    assert.deepEqual(after.state, Uint8Array.of(55));
    assert.equal(after.pending, null);
    assert.equal(after.completed[0].receipts.size, 2);
    assert.equal(db.prepare('SELECT count(*) AS n FROM effects').get().n, 2);
    const attempts = db.prepare('SELECT * FROM attempts ORDER BY rowid').all();
    assert.deepEqual(
      attempts.map((row) => row.sink),
      ['stock', 'ledger', 'ledger'],
    );
    assert.equal(attempts[1].token, attempts[2].token);
    assert.throws(() => store.compareAndSwap('orders', 1n, 'x'), /read-only/);
  } finally {
    store.close();
    store.close();
    db.close();
  }
  assert.equal(run(cli, 'checkpoints', 'inspect', path, 'unknown').status, 1);
  assert.equal(run(cli, 'bad').status, 1);
  assert.equal(run(cli, '--help').status, 0);
});
