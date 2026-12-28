import assert from 'node:assert/strict';
import { writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { test } from 'node:test';
import { Pipeline, fromRows, jsonFiles } from 'lakeflow-typescript';
import { temporary } from './temp.mjs';

test('a rounded account ID rolls back the batch and exact input resumes after restart', async (t) => {
  const directory = temporary(t);
  const checkpoint = join(directory, 'accounts.sqlite');
  function open() {
    const p = new Pipeline('accounts', { checkpoint });
    const events = p.connect('events', jsonFiles(directory));
    p.autoCdc('current', events, { keys: ['id'], sequenceBy: (row) => row.seq });
    p.aggregateByKey('counts', events, ['id'], { n: 0 }, (a) => ({ n: a.n + 1 }));
    return p;
  }
  writeFileSync(join(directory, 'first.jsonl'), '{"id":9007199254740992,"seq":1,"amount":1e20}');
  await open().run();
  const next = join(directory, 'next.jsonl');
  const update = '{"id":9007199254740992,"seq":2,"amount":3}\n';
  writeFileSync(next, update + '{"id":9.007199254740993e15,"seq":3,"amount":4}');
  await assert.rejects(open().run(), /Unsafe integer.*id.*bigint or string/);
  const prior = open();
  assert.equal(prior.history(1)[0].version, 1);
  assert.deepEqual(prior.read('events'), [{ id: 9007199254740992n, seq: 1, amount: 1e20 }]);
  assert.deepEqual(prior.read('current'), prior.read('events'));
  assert.deepEqual(prior.read('counts'), [{ id: 9007199254740992n, n: 1 }]);

  writeFileSync(next, update + '{"id":9007199254740993,"seq":3,"amount":4}');
  await open().run();
  await open().run();
  assert.deepEqual(open().read('current'), [
    { id: 9007199254740992n, seq: 2, amount: 3 },
    { id: 9007199254740993n, seq: 3, amount: 4 },
  ]);
  assert.deepEqual(open().read('counts'), [
    { id: 9007199254740992n, n: 2 },
    { id: 9007199254740993n, n: 1 },
  ]);
});

test('grouping and snapshots check each component of a composite key', async () => {
  for (const snapshot of [false, true]) {
    const p = new Pipeline('accounts');
    const events = p.connect('events', fromRows([{ shop: 'A', id: Number.MIN_SAFE_INTEGER - 1 }]));
    const keys = ['shop', 'id'];
    if (snapshot) p.autoCdcFromSnapshot('current', events, { keys, version: () => 1 });
    else p.aggregateByKey('counts', events, keys, { n: 0 }, (a) => ({ n: a.n + 1 }));
    await assert.rejects(p.run(), /Unsafe integer.*id.*bigint or string/);
  }
});

test('CDC and snapshot history require exact integer positions and accept fractional positions', async () => {
  for (const snapshot of [false, true]) {
    const p = new Pipeline('positions');
    const rows = [{ id: Number.MIN_SAFE_INTEGER, seq: 0.5 }];
    const events = p.connect('events', fromRows(rows));
    const options = { keys: ['id'], storedAs: 2 };
    if (snapshot) p.autoCdcFromSnapshot('history', events, { ...options, version: () => rows.at(-1).seq });
    else p.autoCdc('history', events, { ...options, sequenceBy: (row) => row.seq });
    await p.run();
    rows.push({ id: Number.MAX_SAFE_INTEGER, seq: Number.MAX_SAFE_INTEGER + 1 });
    await assert.rejects(p.run(), /Unsafe integer.*bigint or string/);
    assert.equal(p.read('history').length, 1);
    rows[1].seq = Number.MAX_SAFE_INTEGER;
    await p.run();
    assert.deepEqual(
      p.read('history').map((row) => row.__START_AT),
      [0.5, Number.MAX_SAFE_INTEGER],
    );
  }
});
