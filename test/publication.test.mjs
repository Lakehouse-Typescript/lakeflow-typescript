import assert from 'node:assert/strict';
import { test } from 'node:test';
import { join } from 'node:path';
import { createTable, s } from 'delta-typescript';
import { defineSchema, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { Pipeline, fromRows } from 'lakeflow';
import { deltaChanges } from 'lakeflow/delta';
import { icebergChanges } from 'lakeflow/iceberg';
import { temporary } from './temp.mjs';

for (const format of ['delta', 'iceberg']) {
  test(
    format + ' snapshot identity agrees across bootstrap, bounded reads, checkpoints and retries',
    async (t) => {
      const root = temporary(t);
      const path = join(root, 'events');
      const table =
        format === 'delta'
          ? await createTable(path, s.struct({ id: s.long() }), { changeDataFeed: true, rows: [{ id: 1n }] })
          : await (
              await LocalTable.create(path, defineSchema([required('id', 'long')]), { formatVersion: 2 })
            ).append([{ id: 1n }]);
      const history = format === 'delta' ? deltaChanges : icebergChanges;
      const open = () => {
        const p = new Pipeline('reader', { checkpoint: join(root, 'progress') });
        const feed = p.connect('changes', history(path, { keys: ['id'], maxCommits: 1 }));
        return { p, feed };
      };
      const { p, feed } = open();
      await p.run();
      const first = p.snapshot(feed);
      await table.append([{ id: 9007199254740993n }]);
      const latest = history(path, { keys: ['id'], initial: 'snapshot' });
      const current = latest.snapshot((await latest.read()).cursor);
      const full = history(path, { keys: ['id'] });
      assert.equal(full.snapshot((await full.read()).cursor), current);
      assert.notEqual(current, first);
      const after = open();
      assert.equal(after.p.snapshot(after.feed), first);
      await after.p.run();
      assert.equal(after.p.snapshot(after.feed), current);
      await after.p.run();
      assert.equal(after.p.snapshot(after.feed), current);
      assert.throws(() => after.p.snapshot(feed), /Unknown dataset/);
    },
  );
}

test('publication resumes the original range and binds a writer to one stream generation', async (t) => {
  const checkpoint = join(temporary(t), 'progress');
  const data = [{ id: 9007199254740993n }, { id: 2n }, { id: 3n }];
  const open = () => {
    const p = new Pipeline('orders', { checkpoint });
    const stream = p.connect('input', fromRows(data));
    return { p, stream };
  };
  const { p, stream } = open();
  await p.run();
  assert.throws(() => p.snapshot(stream), /versioned/);
  const state = { source: p.publicationSource(stream), offsets: new Map(), pending: null };
  const writer = {
    async snapshot() {
      return structuredClone(state);
    },
    async run(batch, write) {
      if (state.pending) {
        assert.deepEqual(batch, state.pending);
      }
      state.pending = batch;
      await write('archive');
      await write('mirror');
      state.offsets.set(0, batch.ranges[0].to);
      state.pending = null;
    },
  };
  await assert.rejects(
    p.publish(
      stream,
      writer,
      () => {
        throw new Error('lost reply');
      },
      { batchSize: 2 },
    ),
    /lost reply/,
  );
  data.push({ id: 4n });
  const next = open();
  await next.p.run();
  const ranges = [];
  const send = async (rows, sink) => {
    if (sink === 'archive') {
      rows[0].id = 0n;
    } else {
      ranges.push(rows.map((row) => row.id));
    }
    return sink;
  };
  assert.equal(await next.p.publish(next.stream, writer, send, { batchSize: 1 }), 4);
  assert.deepEqual(ranges, [[9007199254740993n, 2n], [3n], [4n]]);
  assert.equal(await next.p.publish(next.stream, writer, send), 0);
  await next.p.run({ fullRefresh: true });
  await assert.rejects(next.p.publish(next.stream, writer, send), /source changed/);
});

test('older checkpoints acquire distinct publication identities on the next successful update', async (t) => {
  const { DatabaseSync } = await import('node:sqlite');
  const { deserialize, serialize } = await import('node:v8');
  async function upgrade(value) {
    const checkpoint = join(temporary(t), 'progress');
    const p = new Pipeline('orders', { checkpoint });
    const source = p.connect('input', fromRows([{ id: value }]));
    await p.run();
    const db = new DatabaseSync(checkpoint);
    try {
      const old = deserialize(db.prepare('SELECT state FROM pipelines').get().state);
      delete old.incarnation;
      db.prepare('UPDATE pipelines SET state=?').run(serialize(old));
    } finally {
      db.close();
    }
    assert.throws(() => p.publicationSource(source), /initialize publication identity/);
    await p.run();
    const id = p.publicationSource(source);
    await p.run();
    assert.equal(p.publicationSource(source), id);
    return id;
  }
  assert.notEqual(await upgrade(1), await upgrade(2));
});

test('a failed update keeps the last published source identity', async (t) => {
  const pipeline = new Pipeline('events', { checkpoint: join(temporary(t), 'store') });
  let fail = false;
  const input = pipeline.connect('source', {
    id: 'snapshots',
    snapshot: (cursor) => 'v' + cursor,
    read(cursor = 0) {
      return { rows: [{ id: cursor }], cursor: cursor + 1 };
    },
  });
  pipeline.streamingTable('output', input, (rows) => {
    if (fail) {
      throw new Error('retry');
    }
    return rows;
  });
  await pipeline.run();
  fail = true;
  await assert.rejects(pipeline.run(), /retry/);
  assert.equal(pipeline.snapshot(input), 'v1');
  fail = false;
  await pipeline.run();
  assert.equal(pipeline.snapshot(input), 'v2');
});
