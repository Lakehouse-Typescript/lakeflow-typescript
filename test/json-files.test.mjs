import assert from 'node:assert/strict';
import { writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { test } from 'node:test';
import { Pipeline, jsonFiles } from 'lakeflow-typescript';
import { temporary } from './temp.mjs';

for (const bounded of [false, true]) {
  const mode = bounded ? 'bounded' : 'whole-file';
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
