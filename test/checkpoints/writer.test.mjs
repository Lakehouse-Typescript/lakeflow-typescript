import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import {
  CheckpointError,
  MemoryStore,
  fingerprint,
  kafkaOffsets,
  kafkaRanges,
  openWriter,
  readCheckpoint,
} from 'lakeflow/checkpoints';
import { SqliteStore } from 'lakeflow/checkpoints/sqlite';

const spec = { pipeline: 'orders', source: 'kafka/orders#2026', sinks: ['inventory', 'shipping'] };
const batch = (from = 0n, id = String(from)) => ({
  id,
  digest: fingerprint('order-' + id),
  ranges: [{ partition: 1, from, to: from + 1n }],
});
const receipt = ({ sink, token }) => sink + '/' + token;
const code = (expected) => (error) => error instanceof CheckpointError && error.code === expected;
const unreachable = () => assert.fail('unexpected sink invocation');

async function sqlite(t) {
  const path = join(await mkdtemp(join(tmpdir(), 'checkpoint-test-')), 'writer.sqlite');
  const store = new SqliteStore(path);
  t.after(async () => {
    store.close();
    await rm(join(path, '..'), { recursive: true, force: true });
  });
  return { store, path };
}

for (const backend of ['memory', 'sqlite']) {
  const setup = async (t) => (backend === 'memory' ? new MemoryStore() : (await sqlite(t)).store);
  test(backend + ' compare-and-swap protects concurrent creation and replacement', async (t) => {
    const store = await setup(t);
    assert.equal(await store.read('k'), undefined);
    assert.equal(await store.isCurrent('k', 1n), false);
    assert.ok(await store.compareAndSwap('k', undefined, 'a'));
    assert.equal(await store.compareAndSwap('k', undefined, 'b'), false);
    assert.equal(await store.compareAndSwap('k', 99n, 'b'), false);
    assert.ok(await store.compareAndSwap('k', 1n, 'c'));
    const seen = await store.read('k');
    seen.value = 'changed';
    assert.deepEqual(await store.read('k'), { version: 2n, value: 'c' });
    assert.equal(await store.isCurrent('k', 1n), false);
    assert.equal(await store.isCurrent('k', 2n), true);
  });

  test(
    backend + ' partial receipts resume with identical tokens and publish state at the boundary',
    async (t) => {
      const store = await setup(t);
      const start = 9223372036854775807n;
      const config = { ...spec, start: new Map([[1, start]]) };
      const value = {
        ...batch(start),
        ranges: [...batch(start).ranges, { partition: 0, from: 0n, to: 15n }],
        state: Uint8Array.of(1, 0, 2),
      };
      const writer = await openWriter(store, config);
      const calls = [];
      const timeout = new Error('timeout');
      await assert.rejects(
        writer.run(value, (d) => {
          calls.push(d);
          if (d.sink === 'shipping') {
            throw timeout;
          }
          d.batch.state.fill(9);
          d.batch.ranges[0].from = 6n;
          return receipt(d);
        }),
        (e) => e === timeout,
      );
      const saved = await readCheckpoint(store, spec.pipeline);
      assert.deepEqual(saved.offsets, config.start);
      assert.equal(saved.state, null);
      assert.deepEqual(saved.pending.state, value.state);
      assert.deepEqual(saved.pending.receipts, new Map([['inventory', receipt(calls[0])]]));
      saved.pending.state.fill(0);
      saved.pending.receipts.clear();
      saved.offsets.clear();
      for (const changed of [
        { id: 'another' },
        { digest: 'different' },
        { ranges: batch(start).ranges },
        { state: null },
        { state: Uint8Array.of(1, 0, 3) },
      ]) {
        await assert.rejects(writer.run({ ...value, ...changed }, unreachable), code('CONFLICT'));
      }
      const successor = await openWriter(store, { ...spec, sinks: [...spec.sinks].reverse() });
      assert.equal(successor.epoch, 2n);
      await assert.rejects(writer.snapshot(), code('FENCED'));
      const committed = await successor.run({ ...value, ranges: [...value.ranges].reverse() }, (d) => {
        calls.push(d);
        return receipt(d);
      });
      assert.deepEqual(
        calls.map((c) => c.sink),
        ['inventory', 'shipping', 'shipping'],
      );
      assert.equal(calls[1].token, calls[2].token);
      assert.notEqual(calls[0].token, calls[2].token);
      assert.deepEqual(
        committed.offsets,
        new Map([
          [0, 15n],
          [1, start + 1n],
        ]),
      );
      assert.equal(committed.replayed, false);
      assert.equal(committed.receipts.size, 2);
      const final = await successor.snapshot();
      assert.equal(final.pending, null);
      assert.deepEqual(final.state, value.state);
      assert.equal(final.completed.length, 1);
      assert.equal((await successor.run(value, unreachable)).replayed, true);
      await assert.rejects(successor.run({ ...value, digest: 'changed' }, unreachable), code('CONFLICT'));
      await successor.run(batch(start + 1n), receipt);
      assert.deepEqual((await successor.snapshot()).state, value.state);
      const retry = await successor.run(value, unreachable);
      assert.equal(retry.offsets.get(1), start + 2n);
      await successor.run({ ...batch(start + 2n), state: null }, receipt);
      assert.equal((await successor.snapshot()).state, null);
    },
  );

  test(
    backend + ' an owner that loses its epoch during sink I/O never publishes the stale receipt',
    async (t) => {
      const store = await setup(t);
      const previous = await openWriter(store, spec);
      let next;
      let oldToken;
      await assert.rejects(
        previous.run(batch(), async (d) => {
          oldToken = d.token;
          next = await openWriter(store, spec);
          return 'old';
        }),
        code('FENCED'),
      );
      assert.equal((await next.snapshot()).pending.receipts.size, 0);
      await next.run(batch(), (d) => {
        if (d.sink === 'inventory') {
          assert.equal(d.token, oldToken);
        }
        return receipt(d);
      });
      await assert.rejects(previous.run(batch(), unreachable), code('FENCED'));
    },
  );

  test(
    backend + ' a takeover during a delayed write reply fences the next sink and source acknowledgement',
    async (t) => {
      for (const delayedWrite of [1, 2, 3, 4]) {
        const store = await setup(t);
        let writes = 0;
        let replacement;
        const opening = openWriter(
          {
            read: (key) => store.read(key),
            ...(backend === 'sqlite' && { isCurrent: (key, version) => store.isCurrent(key, version) }),
            async compareAndSwap(...args) {
              const saved = await store.compareAndSwap(...args);
              if (++writes === delayedWrite) {
                replacement = await openWriter(store, spec);
              }
              return saved;
            },
          },
          spec,
        );
        if (delayedWrite === 1) {
          await assert.rejects(opening, code('FENCED'));
          assert.equal((await replacement.snapshot()).pending, null);
          continue;
        }
        const stale = await opening;
        const calls = [];
        const deliver = (d) => {
          calls.push([d.sink, d.epoch]);
          return receipt(d);
        };
        await assert.rejects(stale.run(batch(), deliver), code('FENCED'));
        assert.equal(calls.length, delayedWrite - 2);
        const result = await replacement.run(batch(), deliver);
        assert.equal(result.replayed, delayedWrite === 4);
        assert.deepEqual(result.offsets, new Map([[1, 1n]]));
        assert.deepEqual(
          calls,
          spec.sinks.map((sink, index) => [sink, index < delayedWrite - 2 ? 1n : 2n]),
        );
      }
    },
  );

  test(backend + ' a takeover during a delayed read fences resumed and completed batches', async (t) => {
    for (const completed of [false, true]) {
      const store = await setup(t);
      let takeover = false;
      let replacement;
      const stale = await openWriter(
        {
          async read(key) {
            const previous = await store.read(key);
            if (takeover) {
              takeover = false;
              replacement = await openWriter(store, spec);
            }
            return previous;
          },
          ...(backend === 'sqlite' && { isCurrent: (key, version) => store.isCurrent(key, version) }),
          compareAndSwap: (...args) => store.compareAndSwap(...args),
        },
        spec,
      );
      if (completed) {
        await stale.run(batch(), receipt);
      } else {
        await assert.rejects(
          stale.run(batch(), (d) => {
            if (d.sink === 'shipping') {
              throw new Error('lost receipt');
            }
            return receipt(d);
          }),
          /lost receipt/,
        );
      }
      takeover = true;
      await assert.rejects(stale.run(batch(), unreachable), code('FENCED'));
      const result = await replacement.run(batch(), receipt);
      assert.equal(result.replayed, completed);
    }
  });

  test(
    backend + ' a compacted partition starts at zero alongside an existing cursor and survives takeover',
    async (t) => {
      const store = await setup(t);
      const first = await openWriter(store, spec);
      await first.run(batch(), receipt);
      const records = [
        { topic: 'orders', partition: 4, offset: '9007199254740993' },
        { topic: 'orders', partition: 1, offset: 1n },
        { topic: 'orders', partition: 4, offset: 9007199254740996n },
      ];
      const start = (await first.snapshot()).offsets;
      assert.throws(() => kafkaRanges(records, { start }), code('GAP'));
      const ranges = kafkaRanges(records, { start, allowGaps: true });
      assert.deepEqual(ranges, [
        { partition: 1, from: 1n, to: 2n },
        { partition: 4, from: 0n, to: 9007199254740997n },
      ]);
      const page = { id: 'compacted', digest: 'orders-v1', ranges };
      await assert.rejects(
        first.run(page, (d) => {
          if (d.sink === 'shipping') {
            throw new Error('reply lost');
          }
          return receipt(d);
        }),
        /reply lost/,
      );
      const next = await openWriter(store, spec);
      const recovery = await next.snapshot();
      assert.deepEqual(recovery.offsets, start);
      const retry = { ...page, ranges: kafkaRanges(records, { start: recovery.offsets, allowGaps: true }) };
      const committed = await next.run(retry, (d) => {
        assert.equal(d.sink, 'shipping');
        return receipt(d);
      });
      assert.deepEqual(kafkaOffsets('orders', committed.offsets), [
        { topic: 'orders', partition: 1, offset: '2' },
        { topic: 'orders', partition: 4, offset: '9007199254740997' },
      ]);
      assert.equal((await next.run(retry, unreachable)).replayed, true);
    },
  );

  test(
    backend + ' rejects silent source changes, offset gaps and stale retries beyond history',
    async (t) => {
      const store = await setup(t);
      const writer = await openWriter(store, { ...spec, retention: 2 });
      for (const changed of [{ source: 'new-topic' }, { sinks: ['other'] }, { start: new Map([[1, 3n]]) }]) {
        await assert.rejects(openWriter(store, { ...spec, ...changed }), code('CONFLICT'));
      }
      await assert.rejects(writer.run(batch(1n), unreachable), code('GAP'));
      assert.equal((await writer.snapshot()).pending, null);
      for (let n = 0n; n < 5n; n++) {
        await writer.run(batch(n), receipt);
      }
      assert.deepEqual(
        (await writer.snapshot()).completed.map((e) => e.id),
        ['3', '4'],
      );
      await assert.rejects(writer.run(batch(0n), unreachable), code('GAP'));
      await assert.rejects(writer.run(batch(2n, 'other'), unreachable), code('GAP'));
      const other = await openWriter(store, { ...spec, pipeline: 'other' });
      assert.equal((await other.snapshot()).offsets.size, 0);
    },
  );
}

test('a corrupt persisted checkpoint fails closed on inspection and takeover', async () => {
  const store = new MemoryStore();
  await openWriter(store, spec);
  const entry = store.read('orders');
  store.compareAndSwap('orders', entry.version, entry.value.replace('shipping', 'shipping-2'));
  await assert.rejects(readCheckpoint(store, 'orders'), code('CORRUPT'));
  await assert.rejects(openWriter(store, spec), code('CORRUPT'));
  assert.equal(await readCheckpoint(store, 'unknown'), undefined);
});

test('a warm writer detects changed bytes even with an unchanged store version', async () => {
  const store = new MemoryStore();
  const writer = await openWriter(store, spec);
  await writer.run(batch(), receipt);
  const read = store.read.bind(store);
  store.read = (key) => {
    const row = read(key);
    return { ...row, value: row.value.replace('shipping', 'changed') };
  };
  await assert.rejects(writer.run(batch(), unreachable), code('CORRUPT'));
  await assert.rejects(writer.run(batch(1n), unreachable), code('CORRUPT'));
});

test('every durable boundary keeps the exact v1 JSON and checksum across receipt eviction', async () => {
  const store = new MemoryStore();
  const swap = store.compareAndSwap.bind(store);
  const history = [];
  store.compareAndSwap = (key, version, value) => {
    const doc = JSON.parse(value.slice(68));
    const json = JSON.stringify(doc);
    assert.equal(value, 'v1:' + fingerprint(json) + ':' + json);
    history.push(doc.completed.map((entry) => entry.id));
    return swap(key, version, value);
  };
  const writer = await openWriter(store, { ...spec, retention: 2 });
  const ids = ['a"λ', 'b\\😀', 'c\n]'];
  for (const [i, id] of ids.entries()) {
    await writer.run({ ...batch(BigInt(i), id), state: Uint8Array.of(i) }, (d) => id + d.sink);
    const saved = await readCheckpoint(store, spec.pipeline);
    assert.deepEqual(
      saved.completed.map((entry) => entry.id),
      ids.slice(Math.max(i - 1, 0), i + 1),
    );
    assert.equal(saved.completed.at(-1).receipts.get('shipping'), id + 'shipping');
    assert.deepEqual(saved.state, Uint8Array.of(i));
  }
  assert.deepEqual(history.slice(-3), [ids.slice(0, 2), ids.slice(0, 2), ids.slice(1)]);
});

test('uncommitted mutations never leak into a retry or a snapshot', async () => {
  const store = new MemoryStore();
  const writer = await openWriter(store, spec);
  const first = await writer.run(batch(), receipt);
  first.receipts.clear();
  first.ranges[0].to = 99n;
  const swap = store.compareAndSwap.bind(store);
  let writes = 0;
  store.compareAndSwap = (...args) => {
    if (++writes === 2) {
      throw new Error('receipt write failed');
    }
    return swap(...args);
  };
  await assert.rejects(writer.run(batch(1n), receipt), /receipt write failed/);
  const pending = await writer.snapshot();
  assert.equal(pending.pending.receipts.size, 0);
  assert.equal(pending.completed[0].receipts.size, 2);
  assert.equal(pending.completed[0].ranges[0].to, 1n);
  const calls = [];
  await writer.run(batch(1n), (d) => {
    calls.push(d.sink);
    return receipt(d);
  });
  assert.deepEqual(calls, spec.sinks);
  assert.deepEqual(await writer.snapshot(), await readCheckpoint(store, spec.pipeline));
});

test('validation happens before side effects and a failed callback releases the writer', async () => {
  const store = new MemoryStore();
  for (const changed of [
    { source: '' },
    { pipeline: '\ud800' },
    { sinks: [] },
    { sinks: ['x', 'x'] },
    { sinks: ['nul\0'] },
    { start: new Map([[0, -1n]]) },
    { retention: 0 },
  ]) {
    await assert.rejects(openWriter(store, { ...spec, ...changed }), code('INVALID'));
  }
  const writer = await openWriter(store, spec);
  for (const change of [
    { id: ' ' },
    { digest: '' },
    { ranges: [] },
    { state: {} },
    { ranges: [{ partition: 0, from: 0, to: 1n }] },
    { ranges: [{ partition: 0, from: 1n, to: 1n }] },
    { ranges: [...batch().ranges, ...batch().ranges] },
  ]) {
    await assert.rejects(writer.run({ ...batch(), ...change }, unreachable), code('INVALID'));
  }
  await assert.rejects(
    writer.run(batch(), () => ''),
    code('INVALID'),
  );
  const commit = await writer.run(batch(), async (d) => {
    await assert.rejects(writer.run(batch(), unreachable), code('BUSY'));
    return receipt(d);
  });
  assert.equal(commit.offsets.get(1), 1n);
});

test('cancellation after delivery keeps the first durable receipt and resumes the second', async () => {
  const store = new MemoryStore();
  const writer = await openWriter(store, spec);
  const controller = new AbortController();
  await assert.rejects(
    writer.run(
      batch(),
      (d) => {
        controller.abort();
        return receipt(d);
      },
      { signal: controller.signal },
    ),
    { name: 'AbortError' },
  );
  assert.equal((await writer.snapshot()).pending.receipts.size, 1);
  await writer.run(batch(), (d) => {
    assert.equal(d.sink, 'shipping');
    return receipt(d);
  });
});

test('Kafka inputs stay exact and only explicit compaction allows skipped offsets', () => {
  const position = (offset, partition = 0) => ({ topic: 'x', partition, offset });
  assert.deepEqual(kafkaRanges([position('9007199254740992'), position(1, 1), position(9007199254740993n)]), [
    { partition: 0, from: 9007199254740992n, to: 9007199254740994n },
    { partition: 1, from: 1n, to: 2n },
  ]);
  for (const value of [9007199254740992, -1n, null, '-1', '1.1', '1e0', '+1', '']) {
    assert.throws(() => kafkaRanges([position(value)]), code('INVALID'));
  }
  assert.throws(() => kafkaRanges([position(0), { ...position(1), topic: 'y' }]), code('INVALID'));
  assert.throws(() => kafkaRanges([position(1), position(1)], { allowGaps: true }), code('GAP'));
  assert.throws(() => kafkaRanges([position(1), position(3)]), code('GAP'));
  assert.deepEqual(kafkaRanges([position(1), position(3)], { allowGaps: true }), [
    { partition: 0, from: 1n, to: 4n },
  ]);
  assert.deepEqual(kafkaOffsets('x', new Map([[1, 9007199254740993n]])), [position('9007199254740993', 1)]);
});

test('Kafka gap skipping requires a boolean before consuming records', () => {
  const start = new Map();
  const records = [{ topic: 'orders', partition: 0, offset: 10n }];
  for (const allowGaps of ['false', 'true', 1, 0, {}, null]) {
    const iterator = records.values();
    assert.throws(() => kafkaRanges(iterator, { start, allowGaps }), code('INVALID'));
    assert.equal(iterator.next().value, records[0]);
  }
  assert.throws(() => kafkaRanges(records, { start, allowGaps: false }), code('GAP'));
  assert.deepEqual(kafkaRanges(records, { start, allowGaps: true }), [{ partition: 0, from: 0n, to: 11n }]);
});

test('compaction starts at a supplied cursor and preserves Kafka Platform commit types', () => {
  const record = { topic: 'sensors', partition: 1, offset: 31n };
  const start = new Map([[1, 25n]]);
  assert.throws(() => kafkaRanges([record], { start }), code('GAP'));
  assert.deepEqual(kafkaRanges([record], { start, allowGaps: true }), [{ partition: 1, from: 25n, to: 32n }]);
  assert.deepEqual(kafkaOffsets('sensors', new Map([[1, 31n]]), 'bigint'), [record]);
  assert.throws(() => kafkaOffsets('sensors', start, 'invalid'), code('INVALID'));
});

test('compare-and-swap exposes a single winner when two owners claim the same version', async () => {
  const store = new MemoryStore();
  const claims = await Promise.allSettled([openWriter(store, spec), openWriter(store, spec)]);
  assert.equal(claims.filter((c) => c.status === 'fulfilled').length, 1);
  assert.equal(claims.find((c) => c.status === 'rejected').reason.code, 'FENCED');
});

test('a lost store response after final CAS recovers the completed receipt and original offset', async () => {
  const store = new MemoryStore();
  let calls = 0;
  const writer = await openWriter(
    {
      read: (key) => store.read(key),
      async compareAndSwap(...args) {
        const result = store.compareAndSwap(...args);
        if (++calls === 4) {
          throw new Error('store reply lost');
        }
        return result;
      },
    },
    spec,
  );
  await assert.rejects(writer.run(batch(), receipt), /store reply lost/);
  const commit = await writer.run(batch(), unreachable);
  assert.equal(commit.replayed, true);
  assert.deepEqual(commit.offsets, new Map([[1, 1n]]));
  assert.equal(commit.receipts.size, 2);
});
