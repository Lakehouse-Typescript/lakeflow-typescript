import assert from 'node:assert/strict';
import { writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { test } from 'node:test';
import { Pipeline, jsonFiles } from 'lakeflow-typescript';
import { temporary } from './temp.mjs';

for (const bounded of [false, true]) {
  const mode = bounded ? 'bounded' : 'whole-file';
  test(`${mode} JSON Lines snapshots each custom decoder result before reuse`, async (t) => {
    const dir = temporary(t);
    writeFileSync(join(dir, 'events.jsonl'), '{"n":1}\n{"n":2}\n{"n":3}');
    const scratch = { detail: { n: 0 } };
    const decode = ({ n }) => {
      scratch.detail.n = n;
      return scratch;
    };
    const source = jsonFiles(dir, bounded ? { batchSize: 2, decode } : decode);
    const first = await source.read();
    const second = await source.read(first.cursor);
    scratch.detail.n = 42;
    assert.equal(first.rows.length, bounded ? 2 : 3);
    assert.deepEqual(
      [...first.rows, ...second.rows],
      [1, 2, 3].map((n) => ({ detail: { n } })),
    );
    assert.deepEqual((await source.read(second.cursor)).rows, []);
  });

  test(`${mode} JSON Lines checks duplicate fields before decoding or advancing CDC`, async (t) => {
    const dir = temporary(t);
    const checkpoint = join(dir, 'accounts.db');
    const first = { id: 1, seq: 1, city: 'Oslo' };
    const file = join(dir, 'updates.jsonl');
    const seen = [];
    const decode = (row) => {
      seen.push(row);
      return row;
    };
    function open() {
      const pipeline = new Pipeline('orders', { checkpoint });
      const feed = pipeline.connect('feed', jsonFiles(dir, bounded ? { batchSize: 1, decode } : decode));
      pipeline.autoCdc('current', feed, { keys: ['id'], sequenceBy: (r) => r.seq });
      return pipeline;
    }
    writeFileSync(join(dir, 'first.ndjson'), JSON.stringify(first));
    await open().run();
    for (const invalid of [
      '{"id":9007199254740993,"\\u0069d":1,"seq":2}',
      '{"id":1,"seq":2,"addresses":[{"city":"Oslo","city":"Paris"}]}',
      '{"id":1,"seq":2,"a\\"b":true,"a\\u0022b":false}',
    ]) {
      writeFileSync(file, '\r\n' + invalid);
      await assert.rejects(open().run(), /Duplicate JSON field.*updates\.jsonl:2/);
      assert.deepEqual(seen, [first]);
      assert.deepEqual(open().read('current'), [first]);
      assert.equal(open().history(1)[0].version, 1);
    }
    const fixed = {
      id: 1,
      seq: 2,
      city: 'Paris',
      addresses: [{ city: 'Oslo' }, { city: 'Paris' }],
      'a:b': 'a:\\"b, { "id": 1 }',
      ['__proto__']: { id: 0 },
    };
    writeFileSync(file, JSON.stringify(fixed));
    await open().run();
    await open().run();
    assert.deepEqual(seen, [first, fixed]);
    assert.deepEqual(open().read('current'), [fixed]);
  });

  test(`${mode} JSON Lines decodes complete UTF-8 characters across read boundaries`, async (t) => {
    const dir = temporary(t);
    const prefix = '{"id":"';
    const id = 'a'.repeat(65535 - prefix.length) + '🌲\uFFFD';
    writeFileSync(join(dir, 'events.jsonl'), JSON.stringify({ id }) + '\r\n');
    const source = bounded ? jsonFiles(dir, { batchSize: 1 }) : jsonFiles(dir);
    assert.deepEqual((await source.read()).rows, [{ id }]);
  });

  for (const ending of ['\n', '']) {
    const boundary = ending ? 'newline' : 'EOF';
    test(`${mode} JSON Lines rejects malformed UTF-8 at ${boundary} before checkpointing`, async (t) => {
      const dir = temporary(t);
      const checkpoint = join(dir, 'db');
      const path = join(dir, 'events.jsonl');
      const first = '{"id":"東京","seq":1}\r\n\n';
      writeFileSync(
        path,
        Buffer.concat([
          Buffer.from(first + '{"id":"'),
          Buffer.from([0xff]),
          Buffer.from('","seq":2}' + ending),
        ]),
      );
      function open() {
        const p = new Pipeline('accounts', { checkpoint });
        const input = p.connect('feed', bounded ? jsonFiles(dir, { batchSize: 1 }) : jsonFiles(dir));
        p.autoCdc('current', input, { keys: ['id'], sequenceBy: (row) => row.seq });
        return p;
      }
      if (bounded) assert.equal((await open().run()).hasMore, true);
      for (let attempt = 0; attempt < 2; attempt++) {
        await assert.rejects(open().run(), /Invalid UTF-8 in events\.jsonl:3/);
        assert.equal(open().history(1)[0].version, bounded ? 1 : 0);
        if (bounded) assert.deepEqual(open().read('current'), [{ id: '東京', seq: 1 }]);
      }
      writeFileSync(path, first + '{"id":"Oslo","seq":2}' + ending);
      await open().run({ fullRefresh: bounded });
      if (bounded) await open().run();
      assert.deepEqual(open().read('current'), [
        { id: '東京', seq: 1 },
        { id: 'Oslo', seq: 2 },
      ]);
    });
  }

  test(`${mode} JSON Lines decoders receive exact nested integers and retain other JSON values`, async (t) => {
    const dir = temporary(t);
    const line =
      '{"id":9007199254740993,"limits":[9007199254740991,-9007199254740991,9007199254740992,' +
      '-9007199254740992,{"min":-9223372036854775808,"max":18446744073709551615}],' +
      '"other":[-0,1.25,9007199254740993.0,9007199254740993e0,1e20,"9007199254740993",true,null]}';
    writeFileSync(join(dir, 'events.ndjson'), line);
    const decode = (value) => {
      assert.equal(value.id, 9007199254740993n);
      return { ...value, id: String(value.id) };
    };
    const source = jsonFiles(dir, bounded ? { batchSize: 1, decode } : decode);
    const batch = await source.read();
    assert.deepEqual(batch.rows, [
      {
        id: '9007199254740993',
        limits: [
          Number.MAX_SAFE_INTEGER,
          Number.MIN_SAFE_INTEGER,
          9007199254740992n,
          -9007199254740992n,
          { min: -9223372036854775808n, max: 18446744073709551615n },
        ],
        other: [-0, 1.25, 9007199254740992, 9007199254740992, 1e20, '9007199254740993', true, null],
      },
    ]);
    assert.deepEqual((await source.read(batch.cursor)).rows, []);
  });

  test(`${mode} JSON Lines keeps adjacent account IDs distinct across checkpointed groups and CDC`, async (t) => {
    const dir = temporary(t);
    const checkpoint = join(dir, 'db');
    writeFileSync(
      join(dir, 'accounts.jsonl'),
      '{"id":9007199254740992,"seq":1,"name":"A"}\n{"id":9007199254740993,"seq":2,"name":"B"}',
    );
    function open() {
      const p = new Pipeline('accounts', { checkpoint });
      const input = p.connect('feed', bounded ? jsonFiles(dir, { batchSize: 1 }) : jsonFiles(dir));
      p.aggregateByKey('totals', input, ['id'], { n: 0 }, (a) => ({ n: a.n + 1 }));
      p.autoCdc('current', input, { keys: ['id'], sequenceBy: (row) => row.seq, except: ['seq'] });
      return p;
    }
    if (bounded) assert.equal((await open().run()).hasMore, true);
    await open().run();
    writeFileSync(join(dir, 'updates.ndjson'), '{"id":9007199254740992,"seq":3,"name":"A2"}');
    await open().run();
    const restored = open();
    assert.deepEqual(restored.read('totals'), [
      { id: 9007199254740992n, n: 2 },
      { id: 9007199254740993n, n: 1 },
    ]);
    assert.deepEqual(restored.read('current'), [
      { id: 9007199254740992n, name: 'A2' },
      { id: 9007199254740993n, name: 'B' },
    ]);
  });
}
