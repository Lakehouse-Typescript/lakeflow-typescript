import assert from 'node:assert/strict';
import test from 'node:test';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { FoundationDBStore } from 'lakeflow/coordination';
import { openWriter } from 'lakeflow/checkpoints';
import { repoFor } from './catalog.mjs';
const { open } = await import(pathToFileURL(join(repoFor('foundationdb-typescript'), 'dist/index.js')));

test('transactional checkpoint CAS across connections, chunks, restarts and stale owners', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'fdb-check-'));
  const path = join(dir, 'store.db');
  const db = open({ path }),
    other = open({ path });
  t.after(async () => {
    db.close();
    other.close();
    await rm(dir, { recursive: true, force: true });
  });
  const a = new FoundationDBStore(db),
    b = new FoundationDBStore(other);
  const large = 'x'.repeat(89999) + '📦'.repeat(30000);
  assert.deepEqual(
    (await Promise.all([a, b].map((store) => store.compareAndSwap('key', undefined, large)))).sort(),
    [false, true],
  );
  assert.deepEqual(await a.read('key'), { version: 1n, value: large });
  assert.equal(await a.compareAndSwap('key', 1n, 'small'), true);
  assert.equal(await b.compareAndSwap('key', 1n, 'old'), false);
  assert.equal((await b.read('key')).value, 'small');
  assert.equal(await new FoundationDBStore(other, 'other').read('key'), undefined);
  const cfg = { pipeline: 'payments', source: 'v1', sinks: ['first', 'second'] };
  const batch = { id: 'a', digest: '1', ranges: [{ partition: 0, from: 0n, to: 1n }] };
  const writer = await openWriter(a, cfg);
  await assert.rejects(
    writer.run(batch, (d) => {
      if (d.sink === 'second') {
        throw new Error('stop');
      }
      return d.token;
    }),
    /stop/,
  );
  const next = await openWriter(b, cfg);
  await assert.rejects(writer.snapshot(), { code: 'FENCED' });
  const calls = [];
  await next.run(batch, (d) => {
    calls.push(d.sink);
    return d.token;
  });
  assert.deepEqual(calls, ['second']);
  const reopened = open({ path });
  try {
    const current = await openWriter(new FoundationDBStore(reopened), cfg);
    assert.equal((await current.snapshot()).offsets.get(0), 1n);
  } finally {
    reopened.close();
  }
});

test('the embedded transactional backend recovers the same simulated delivery history', async () => {
  const { simulateDelivery } = await import('lakeflow/simulation');
  const db = open();
  try {
    const options = { seed: 41, rounds: 30 };
    const run = await simulateDelivery({ ...options, store: new FoundationDBStore(db) });
    assert.equal(run.ok, true);
    assert.deepEqual(run, await simulateDelivery(options));
  } finally {
    db.close();
  }
});
