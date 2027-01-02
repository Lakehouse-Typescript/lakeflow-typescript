import test from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { join, resolve } from 'node:path';
import { readdir, writeFile } from 'node:fs/promises';
import { temporary } from '../temp.mjs';
import { Pipeline, fromRows } from 'lakeflow';
import { publication } from 'lakeflow/recovery';
import { icebergDestination } from 'lakeflow/iceberg';
import { deltaDestination } from 'lakeflow/delta';
import { LocalTable } from 'iceberg-typescript/table';
import { defineSchema, required } from 'iceberg-typescript';
import { createTable, openTable, s } from 'delta-typescript';

test('managed recovery distinguishes a completed update from partial delivery and drift', async (t) => {
  const dir = temporary(t);
  const delta = join(dir, 'delta'),
    ice = join(dir, 'ice');
  await createTable(delta, s.struct({ id: s.long(), cents: s.integer() }));
  await LocalTable.create(ice, defineSchema([required('id', 'long'), required('cents', 'int')]), {
    formatVersion: 2,
  });
  const data = [
    { id: 9007199254740993n, cents: 100, _change_type: 'insert', _commit_version: 1n },
    { id: 2n, cents: 300, _change_type: 'insert', _commit_version: 1n },
    { id: 9007199254740993n, cents: 200, _change_type: 'update_postimage', _commit_version: 2n },
    { id: 2n, cents: 300, _change_type: 'delete', _commit_version: 2n },
  ];
  const keys = ['id'];
  async function open(crash, batchSize) {
    const p = new Pipeline('orders', { checkpoint: join(dir, 'pipeline') });
    const feed = p.connect('feed', fromRows(data));
    const expected = p.autoCdc('result', feed, {
      keys,
      sequenceBy: (r) => r._commit_version,
      applyAsDeletes: (r) => r._change_type === 'delete',
      except: ['_change_type', '_commit_version'],
    });
    const dest = await deltaDestination(delta, keys);
    const targets = [
      await icebergDestination(ice, keys),
      {
        ...dest,
        async write(rows, d) {
          if (crash === 'before') {
            throw new Error('outage');
          }
          const receipt = await dest.write(rows, d);
          if (crash === 'after') {
            throw new Error('lost acknowledgement');
          }
          return receipt;
        },
      },
    ];
    return publication(p, feed, {
      store: join(dir, 'ledger'),
      name: 'out',
      batchSize,
      targets,
      expected,
      compare: { keys, runRows: 2 },
    });
  }
  const first = await open('before', 2);
  assert.equal((await first.status()).execution, 'idle');
  await assert.rejects(first.run(), /outage/);
  const partial = await first.status();
  assert.equal(partial.execution, 'completed');
  assert.equal(partial.delivery, 'pending');
  assert.deepEqual(
    partial.targets.map((x) => x.offset),
    [2n, 0n],
  );
  assert.equal((await first.verify()).verification, 'waiting');
  assert.equal((await first.diagnose()).next, 'resume');
  assert.equal((await first.status()).epoch, partial.epoch);
  const second = await open('after', 1);
  await assert.rejects(second.resume(), /lost acknowledgement/);
  const last = await open(null, 1);
  const report = await last.resume();
  assert.equal(report.ok, true);
  assert.equal(report.offset, 4n);
  assert.equal(report.reports.length, 2);
  for (const entry of report.reports) {
    assert.equal(entry.matched, 1);
    assert.ok(entry.snapshot);
  }
  assert.equal((await last.resume()).delivered, 0);
  assert.equal((await last.status()).verification, 'unchecked');
  const changed = await (await openTable(delta)).update({ where: 'cents = 200', values: { cents: 199 } });
  const drift = await last.diagnose();
  assert.equal(drift.ok, false);
  assert.equal(drift.verification, 'mismatch');
  assert.equal(drift.actions[0].changed, 1);
  assert.equal(drift.actions[0].samples[0].key.id, 9007199254740993n);
  assert.equal((await openTable(delta)).version, changed.version);
  await last.pipeline.run({ fullRefresh: true });
  await assert.rejects(last.resume(), { code: 'CONFLICT' });
  await assert.rejects(last.status(), /fresh ledger/);
});

test('one CLI supports persistent publication, status, verification and read-only diagnosis', async (t) => {
  const cwd = temporary(t);
  const command = (name, ...args) =>
    spawnSync(process.execPath, [resolve('dist/cli.js'), name, resolve('examples/recovery.mjs'), ...args], {
      cwd,
      encoding: 'utf8',
    });
  function check(name, status, ...args) {
    const r = command(name, ...args);
    assert.equal(r.status, status, r.stderr);
    return JSON.parse(r.stdout);
  }
  assert.equal(check('status', 0).execution, 'idle');
  assert.equal(check('repair', 1, '--dry-run').next, 'run');
  assert.deepEqual(await readdir(cwd), []);
  assert.equal(check('run', 0).verification, 'matched');
  assert.equal(check('status', 0).delivery, 'delivered');
  assert.equal(check('resume', 0).delivered, 0);
  assert.equal(check('verify', 0).reports[0].matched, 2);
  await writeFile(join(cwd, 'east.ndjson'), '{"id":"42","cents":40}');
  assert.equal(check('verify', 1).verification, 'mismatch');
  assert.equal(check('doctor', 1).next, 'review');
  assert.equal(check('repair', 1, '--dry-run').actions[0].missing, 1);
  assert.equal(command('repair').status, 1);
});

test('matching the previous committed state still reports a failed update and guards concurrent readback', async () => {
  const { MemoryStore } = await import('lakeflow/checkpoints');
  const db = new MemoryStore();
  const data = [{ id: 1, cents: 100 }];
  const p = new Pipeline('orders');
  const feed = p.connect('in', fromRows(data));
  let advance = false;
  const target = {
    name: 'copy',
    rows: [],
    write(rows, d) {
      this.rows.push(...rows);
      return d.token;
    },
    async read() {
      if (advance) {
        await p.run();
      }
      return { snapshot: 'a', rows: this.rows };
    },
  };
  const options = { name: 'out', store: db, expected: feed, targets: [target], compare: { keys: ['id'] } };
  assert.throws(() => publication(p, feed, { ...options, compare: { keys: ['id', 'id'] } }), /distinct/);
  const job = publication(p, feed, options);
  assert.equal((await job.run()).ok, true);
  data[0].cents = 200;
  await assert.rejects(job.run(), /Append-only/);
  const result = await job.diagnose();
  assert.equal(result.execution, 'failed');
  assert.equal(result.verification, 'matched');
  assert.equal(result.ok, false);
  assert.equal(result.next, 'run');
  data[0].cents = 100;
  advance = true;
  await assert.rejects(job.verify(), /changed during verification/);
});
