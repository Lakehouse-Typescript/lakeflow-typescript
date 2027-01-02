import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { sync } from 'lakeflow/search';
import { buildHybridIndex } from 'lakeflow/search/local';
import { IndexFlatCosine } from 'faiss-typescript';

const start = 9007199254740993n;
const documents = Array.from({ length: 1153 }, (_, i) => ({
  id: start + BigInt(i),
  text: i % 3 === 0 ? 'red train ' + i : 'green train ' + i,
}));
const key = (row) => row.text;
function embed(row) {
  if (row.text.includes('blue')) {
    return [0, 1];
  }
  return row.text.includes('red') ? [1, 0] : [1, 1];
}
const change = (row, v, op = 'update_postimage') => ({
  ...row,
  _change_type: op,
  _commit_version: BigInt(v),
});
const replacement = { id: start, text: 'blue train' };
const batches = [
  documents.map((row) => change(row, 1, 'insert')),
  [
    change({ ...replacement, text: 'transient' }, 2),
    change(replacement, 3),
    change(documents[1], 3, 'delete'),
    change({ ...documents[2], other: 1 }, 3),
  ],
  [],
];
const dir = process.argv[2] ?? mkdtempSync(join(tmpdir(), 'sync-'));
const checkpoint = join(dir, 'index.sqlite');
function options(top) {
  return {
    checkpoint,
    text: key,
    vector: embed,
    source: {
      id: 'events',
      snapshot: (cursor) => 'v' + cursor,
      read(cursor = 0) {
        return { rows: batches.slice(cursor, top).flat(), cursor: top };
      },
    },
  };
}
if (process.argv[2]) {
  // The lexical manifest has been written inside the transaction.
  IndexFlatCosine.prototype.add = () => process.kill(process.pid, 'SIGKILL');
  await sync(options(2));
  throw new Error('Expected an interrupted vector update');
}

try {
  const initial = await sync(options(1));
  assert.equal(initial.stats.embedded, 1153);
  assert.equal(initial.stats.vectorBlocks, 3);
  const child = spawnSync(process.execPath, [import.meta.filename, dir], { timeout: 30000 });
  assert.equal(child.signal, 'SIGKILL', String(child.stderr));
  const reopened = await sync(options(1));
  assert.deepEqual(reopened.get(start), documents[0]);
  assert.equal(reopened.snapshot, 'v1');
  assert.equal(reopened.stats.embedded, 0);
  assert.equal(reopened.stats.vectorBlocks, 0);
  await assert.rejects(sync({ ...options(2), vector: () => [0, 0] }), /nonzero/);
  assert.equal((await sync(options(1))).snapshot, 'v1');
  const seen = [];
  const updated = await sync({
    ...options(2),
    async vector(row) {
      seen.push(row.id);
      return embed(row);
    },
  });
  assert.deepEqual(seen, [start]);
  assert.deepEqual(updated.stats, { read: 4, indexed: 1, embedded: 1, deleted: 1, vectorBlocks: 1 });
  assert.equal(updated.size, 1152);
  assert.equal(updated.get(start + 1n), undefined);
  assert.deepEqual(updated.get(start), replacement);
  assert.deepEqual(initial.get(start), documents[0]);
  const rebuilt = await buildHybridIndex(
    [replacement, ...documents.slice(2)].map((row) => ({ ...row, vector: embed(row) })),
    { snapshot: updated.snapshot },
  );
  for (const query of [
    { text: 'train' },
    { vector: [1, 0] },
    { text: 'red', vector: [0, 1] },
    { text: 'blue', vector: [0, 1] },
  ]) {
    for (const filter of [() => true, (id) => id % 7n === 0n, (id) => id === start, () => false]) {
      const page = { filter, explain: true, limit: 70, offset: 1, candidates: 150 };
      assert.deepEqual(updated.search(query, page), rebuilt.search(query, page));
    }
  }
  assert.throws(() => updated.search({ text: 'train' }, { snapshot: initial.snapshot }), /mismatch/);
  const feed = options(3);
  const idle = await sync(feed);
  const poll = await sync(feed);
  assert.equal(poll.search, idle.search);
  assert.equal(poll.stats.embedded, 0);
  // A restored checkpoint can reuse the same path and version.
  const path2 = join(dir, 'independent');
  const another = await sync({ ...feed, checkpoint: path2 });
  assert.notEqual(another.search, idle.search);
  assert.equal(another.size, idle.size);
  assert.equal(idle.snapshot, 'v3');
  assert.equal(idle.stats.indexed, 0);
  await assert.rejects(sync({ ...options(3), revision: 'v2' }), /revision/);
  const config = options(4);
  config.source.read = () => ({
    cursor: 4,
    rows: [change(replacement, 4), change(replacement, 4, 'delete')],
  });
  await assert.rejects(sync(config), /Duplicate/);
  const next = () => ({
    ...options(4),
    source: {
      ...options(4).source,
      read: () => ({ cursor: 4, rows: [change({ ...replacement, text: 'green' }, 4)] }),
    },
  });
  await assert.rejects(
    sync({
      ...next(),
      vector: async (row) => {
        await sync(next());
        return embed(row);
      },
    }),
    /Concurrent/,
  );
  const db = new DatabaseSync(checkpoint);
  assert.equal(db.prepare('PRAGMA integrity_check').get().integrity_check, 'ok');
  db.close();
  // Logical IDs break lexical and cosine ties regardless of delivery order.
  const direct = await sync({ ...options(2), checkpoint: join(dir, 'direct') });
  for (const query of [{ text: 'train' }, { vector: [1, 0] }, { text: 'train', vector: [1, 0] }]) {
    const page = { limit: 1, candidates: 1, explain: true };
    assert.deepEqual(direct.search(query, page), updated.search(query, page));
    assert.deepEqual(direct.search(query, page), rebuilt.search(query, page));
  }
  const stale = next();
  stale.source.read = () => ({ cursor: 5, rows: [change(replacement, 3)] });
  await assert.rejects(sync(stale), /increasing order/);
  const first = options(0);
  first.checkpoint = join(dir, 'empty.sqlite');
  const empty = await sync(first);
  assert.equal(empty.size, 0);
  assert.deepEqual(empty.search({ text: 'red', vector: [1, 0] }).hits, []);
  const add = options(1);
  add.checkpoint = first.checkpoint;
  const single = change({ id: '1', text: 'train' }, 1, 'insert');
  add.source.read = () => ({ cursor: 1, rows: [single, { ...single, id: 1n }] });
  assert.equal((await sync(add)).size, 2);
  add.source.read = () => ({
    cursor: 2,
    rows: [change(single, 2, 'delete'), change({ ...single, id: 1 }, 2, 'delete')],
  });
  assert.equal((await sync(add)).size, 0);
  const mixed = options(1);
  mixed.checkpoint = join(dir, 'ties');
  const ids = [-1000n, -11n, -1n, 0, 2n, 11n, 9007199254740993n, '00', '1', 'a', '雪', '🗺'];
  mixed.source.read = () => ({
    cursor: 1,
    rows: ids
      .slice()
      .reverse()
      .map((id) => change({ id, text: 'same' }, 1, 'insert')),
  });
  const tied = await sync(mixed);
  for (const query of [{ text: 'same' }, { vector: [1, 1] }]) {
    assert.deepEqual(
      tied.search(query, { limit: ids.length }).hits.map((hit) => hit.id),
      ids,
    );
  }
  console.log('Recovered an interrupted search update, embedded one correction and matched a clean rebuild.');
} finally {
  rmSync(dir, { force: true, recursive: true });
}
