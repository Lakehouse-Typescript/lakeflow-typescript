import assert from 'node:assert/strict';
import test from 'node:test';
import { join } from 'node:path';
import { Pipeline, fromPartitions } from 'lakeflow-typescript';
import { temporary } from './temp.mjs';

test('partition readers can reuse a batch across keys and checkpoint restarts', async (t) => {
  const checkpoint = join(temporary(t), 'inventory.sqlite');
  const batch = [{ detail: { id: 0n }, bytes: new Uint8Array(1) }];
  const reads = [];
  const open = () => {
    const p = new Pipeline('inventory', { checkpoint });
    p.connect(
      'items',
      fromPartitions({
        id: 'shelves',
        maxPartitions: 2,
        list: () => ['1', '2', '3'],
        read(key) {
          reads.push(key);
          batch[0].detail.id = 9007199254740992n + BigInt(key);
          batch[0].bytes[0] = Number(key);
          return batch;
        },
      }),
    );
    return p;
  };
  assert.equal((await open().run()).hasMore, true);
  await open().run();
  assert.equal((await open().run()).metrics[0].written, 0);
  assert.deepEqual(reads, ['1', '2', '3']);
  assert.deepEqual(
    open().read('items'),
    [1, 2, 3].map((i) => ({
      detail: { id: 9007199254740992n + BigInt(i) },
      bytes: Uint8Array.of(i),
    })),
  );
});

test('immutable partitions survive restarts, reordering, duplicate keys and late arrivals', async (t) => {
  const checkpoint = join(temporary(t), 'sales.sqlite');
  const names = ['b', 'b', 'empty', 'c'];
  const reads = [];
  let closes = 0;
  function open(maxPartitions, id = 'orders') {
    const pipeline = new Pipeline('shop', { checkpoint });
    pipeline.connect(
      'events',
      fromPartitions({
        id,
        maxPartitions,
        async *list() {
          try {
            yield* names;
          } finally {
            closes++;
          }
        },
        async read(key) {
          reads.push(key);
          return key === 'empty' ? [] : [{ key, amount: 9007199254740993n }];
        },
      }),
    );
    return pipeline;
  }
  assert.equal((await open(2).run()).hasMore, true);
  assert.deepEqual(reads, ['b', 'empty']);
  assert.equal(closes, 1);
  names.splice(0, names.length, 'a', 'c', 'b', 'empty');
  assert.equal((await open(1).run()).hasMore, true);
  assert.equal((await open(4).run()).hasMore, undefined);
  assert.equal((await open(1).run()).metrics[0].written, 0);
  assert.deepEqual(reads, ['b', 'empty', 'a', 'c']);
  assert.deepEqual(
    open(1)
      .read('events')
      .map((row) => row.key),
    ['b', 'a', 'c'],
  );
  await assert.rejects(open(1, 'different-order-feed').run(), /Definition changed/);
  await open(4).run({ fullRefresh: true });
  assert.deepEqual(
    open(1)
      .read('events')
      .map((row) => row.key),
    ['a', 'c', 'b'],
  );
  assert.equal(closes, 5);
});

test('a partial read rolls back keys with the batch and a retry recovers each record once', async () => {
  let fail = true;
  const reads = [];
  const source = fromPartitions({
    id: 'logs',
    list: () => ['one', 'two'],
    maxPartitions: 2,
    read(key) {
      reads.push(key);
      if (key === 'two' && fail) throw new Error('retry this file');
      return [{ key }];
    },
  });
  const pipe = new Pipeline('logs');
  const input = pipe.connect('raw', source);
  await assert.rejects(pipe.run(), /retry this file/);
  fail = false;
  await pipe.run();
  await pipe.run();
  assert.deepEqual(pipe.read(input), [{ key: 'one' }, { key: 'two' }]);
  assert.deepEqual(reads, ['one', 'two', 'one', 'two']);
});

test('the partition cursor stores only keys and lookahead closes before opening another partition', async () => {
  const reads = [];
  const config = {
    id: 'snapshots',
    async *list() {
      yield 'first';
      yield 'second';
      assert.fail('only one unseen key of lookahead is needed');
    },
    read(key) {
      reads.push(key);
      return [{ key, payload: 'x'.repeat(10000) }];
    },
  };
  const previous = Object.freeze(['completed']);
  const batch = await fromPartitions(config).read(previous);
  assert.deepEqual(batch.cursor, ['completed', 'first']);
  assert.deepEqual(reads, ['first']);
  assert.equal(batch.hasMore, true);
  for (const maxPartitions of [0, -1, 1.5, Infinity])
    assert.throws(() => fromPartitions({ ...config, maxPartitions }), RangeError);
  assert.throws(() => fromPartitions({ ...config, id: ' ' }), /name/);
  await assert.rejects(fromPartitions({ ...config, list: () => [''] }).read(), /partition key/i);
  await assert.rejects(fromPartitions({ ...config, list: () => ['x'], read: () => null }).read(), /array/);
});

test('a rejected listing closes its cursor and retries from the committed partition keys', async () => {
  const failure = new Error('listing interrupted');
  const events = [];
  const connector = fromPartitions({
    id: 'retry-list',
    list() {
      let index = 0;
      const keys = ['seen', 'file'];
      return {
        [Symbol.asyncIterator]() {
          return {
            async next() {
              if (index === keys.length) throw failure;
              return { done: false, value: keys[index++] };
            },
            async return() {
              events.push('closed');
              return { done: true };
            },
          };
        },
      };
    },
    read(key) {
      events.push(key);
      return [{ key }];
    },
  });
  const committed = Object.freeze(['seen']);
  await assert.rejects(connector.read(committed), (error) => error === failure);
  assert.deepEqual(events, ['file', 'closed']);
  assert.deepEqual(committed, ['seen']);
});
