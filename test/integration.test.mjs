import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdirSync, writeFileSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { createTable, openTable, s } from 'delta-typescript';
import { Pipeline, fromRows, fileArrivals } from 'lakeflow-typescript';
import { sql } from 'lakeflow-typescript/sql';
import { deltaChanges, publishDelta } from 'lakeflow-typescript/delta';
import { temporary } from './temp.mjs';

test('CLI plans, runs, reads, recovers and replays JSON Lines files across processes', (t) => {
  const cwd = temporary(t);
  mkdirSync(join(cwd, 'inbox'));
  const file = (name, data) => writeFileSync(join(cwd, 'inbox', name), data);
  function cli(command, ...args) {
    return spawnSync(
      process.execPath,
      [resolve('dist/cli.js'), command, resolve('examples/files.mjs'), ...args],
      { cwd, encoding: 'utf8' },
    );
  }
  function run(...args) {
    const child = cli(...args);
    assert.equal(child.status, 0, child.stderr);
    return JSON.parse(child.stdout);
  }
  file('b.jsonl', '{"cents":2}\n{"cents":-1}\n');
  file('ignored.txt', 'other');
  assert.deepEqual(
    run('plan').map((step) => step.name),
    ['bronze', 'silver', 'gold'],
  );
  assert.equal(run('run').metrics[1].dropped, 1);
  assert.equal(run('run').metrics[0].written, 0);
  file('a.ndjson', '{"cents":3}\r\n\ninvalid');
  assert.match(cli('run').stderr, /a.ndjson:3/);
  assert.equal(run('history', '1')[0].status, 'failed');
  assert.deepEqual(run('read', 'gold'), [{ orders: 1, cents: 2 }]);
  file('a.ndjson', '{"cents":3}\n');
  run('run');
  assert.deepEqual(run('read', 'gold'), [{ orders: 2, cents: 5 }]);
  file('b.jsonl', '{"cents":10}\n');
  run('run', '--full-refresh');
  assert.deepEqual(run('read', 'gold'), [{ orders: 2, cents: 13 }]);
  assert.equal(cli('run', '--typo').status, 1);
});

test('embedded Spark SQL handles empty inputs, parameters, bigint counts and restarts', async (t) => {
  const input = [];
  const checkpoint = join(temporary(t), 'state');
  function open() {
    const p = new Pipeline('sales', { checkpoint });
    const src = p.connect('orders', fromRows(input));
    p.materializedView('sales', [src], (rows) =>
      sql(
        'SELECT region, count(*) AS n FROM orders WHERE amount >= $1 GROUP BY region ORDER BY region',
        {
          orders: {
            columns: [
              { name: 'region', type: 'string' },
              { name: 'amount', type: 'integer' },
            ],
            rows,
          },
        },
        [2],
      ),
    );
    return p;
  }
  await open().run();
  assert.deepEqual(open().read('sales'), []);
  input.push({ region: 'south', amount: 1 }, { region: 'north', amount: 2 }, { region: 'north', amount: 3 });
  await open().run();
  assert.deepEqual(open().read('sales'), [{ region: 'north', n: 2n }]);
});

test('Delta feed reads each version once and publishes the resulting CDC snapshot', async (t) => {
  const dir = temporary(t);
  const path = join(dir, 'source');
  const schema = s.struct({ id: s.integer(), city: s.string() });
  let table = await createTable(path, schema, {
    changeDataFeed: true,
    rows: [
      { id: 1, city: 'A' },
      { id: 2, city: 'B' },
    ],
  });
  const checkpoint = join(dir, 'db');
  function open() {
    const p = new Pipeline('places', { checkpoint });
    const feed = p.connect('feed', deltaChanges(path));
    p.autoCdc('current', feed, {
      keys: ['id'],
      sequenceBy: (r) => r._commit_version,
      applyAsDeletes: (r) => r._change_type === 'delete',
      except: ['_change_type', '_commit_version', '_commit_timestamp'],
    });
    return p;
  }
  await open().run();
  table = await table.update({ where: 'id = 1', values: { city: 'C' } });
  table = await table.delete({ where: 'id = 2' });
  const result = await open().run();
  assert.equal(result.metrics[0].written, 2);
  assert.equal((await open().run()).metrics[0].written, 0);
  const output = join(dir, 'output');
  const target = await createTable(output, schema, { rows: [{ id: 3, city: 'old' }] });
  await publishDelta(target, open().read('current'));
  assert.deepEqual(await (await openTable(output)).read(), [{ id: 1, city: 'C' }]);
  const later = deltaChanges(path, 4n);
  const cursor = (await later.read()).cursor;
  table = await table.append([{ id: 3, city: 'D' }]);
  const skipped = await later.read(cursor);
  assert.deepEqual(skipped.rows, []);
  await table.append([{ id: 4, city: 'E' }]);
  assert.deepEqual(
    (await later.read(skipped.cursor)).rows.map((row) => row.city),
    ['E'],
  );
});

test('file arrivals handle late names and cancellation during an idle poll', async (t) => {
  const dir = temporary(t);
  const controller = new AbortController();
  const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(2000)]);
  const stream = fileArrivals(dir, { signal, pollMs: 2 });
  writeFileSync(join(dir, 'z.jsonl'), '{}');
  writeFileSync(join(dir, 'pending.tmp'), '{}');
  assert.deepEqual((await stream.next()).value, ['z.jsonl']);
  writeFileSync(join(dir, 'a.ndjson'), '{}');
  assert.deepEqual((await stream.next()).value, ['a.ndjson']);
  const waiting = stream.next();
  controller.abort();
  assert.equal((await waiting).done, true);
  await assert.rejects(fileArrivals(dir, { pollMs: 0 }).next(), /poll interval/);
});

test('CLI reads multiple pages as one JSON array and handles an empty table', (t) => {
  const cwd = temporary(t);
  const inbox = join(cwd, 'inbox');
  mkdirSync(inbox);
  function invoke(command, ...args) {
    const result = spawnSync(
      process.execPath,
      [resolve('dist/cli.js'), command, resolve('examples/files.mjs'), ...args],
      { cwd, encoding: 'utf8' },
    );
    assert.equal(result.status, 0, result.stderr);
    return JSON.parse(result.stdout);
  }
  invoke('run');
  assert.deepEqual(invoke('read', 'silver'), []);
  const rows = Array.from({ length: 2400 }, (_, i) => ({ cents: i + 1 }));
  writeFileSync(join(inbox, 'a.jsonl'), rows.map((row) => JSON.stringify(row)).join('\n'));
  invoke('run');
  assert.deepEqual(invoke('read', 'silver'), rows);
});
