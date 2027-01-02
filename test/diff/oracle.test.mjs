import test from 'node:test';
import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import { diffRows, diffSorted, diffUnordered } from 'lakeflow/diff';

test('independent SQLite multiset oracle agrees over 125 seeded pairs', async () => {
  const db = new DatabaseSync(':memory:');
  try {
    db.exec('CREATE TABLE data (side INT, tenant TEXT, id INTEGER, value TEXT)');
    const write = db.prepare('INSERT INTO data VALUES (?, ?, ?, ?)');
    const summary = db.prepare(`
      WITH copies AS (
        SELECT tenant, id, value, SUM(side=0) AS a, SUM(side=1) AS b
        FROM data GROUP BY tenant, id, value
      ), pairs AS (
        SELECT tenant, id,
          SUM(MIN(a,b)) AS same, SUM(MAX(a-b,0)) AS l, SUM(MAX(b-a,0)) AS r,
          MAX(SUM(a)-1,0) AS extra_a, MAX(SUM(b)-1,0) AS extra_b
        FROM copies GROUP BY tenant, id
      )
      SELECT COALESCE(SUM(same),0) AS matched, COALESCE(SUM(MIN(l,r)),0) AS changed,
        COALESCE(SUM(MAX(l-r,0)),0) AS leftOnly, COALESCE(SUM(MAX(r-l,0)),0) AS rightOnly,
        COALESCE(SUM(extra_a),0) AS leftDuplicates, COALESCE(SUM(extra_b),0) AS rightDuplicates FROM pairs
    `);
    const scans = [0, 1].map(() => {
      const scan = db.prepare('SELECT tenant, id, value FROM data WHERE side=? ORDER BY tenant, id');
      scan.setReadBigInts(true);
      return scan;
    });
    const config = { keys: ['tenant', 'id'], maxSamples: 5 };
    for (let seed = 0; seed < 125; ++seed) {
      db.exec('DELETE FROM data');
      let n = seed;
      const rnd = (length) => {
        n = (Math.imul(n, 1664525) + 1013904223) >>> 0;
        return Math.floor((n / 4294967296) * length);
      };
      const rows = [[], []];
      for (const side of [0, 1]) {
        const size = rnd(100);
        for (let i = 0; i < size; ++i) {
          const tenant = ['a', '🚚', '\uE000'][rnd(3)];
          const id = [
            null,
            -9223372036854775808n,
            9007199254740992n,
            9007199254740993n,
            9223372036854775807n,
          ][rnd(5)];
          const value = ['aa', 'bb', null, '🚚'][rnd(4)];
          write.run(side, tenant, id, value);
          rows[side].push({ tenant, id, value });
        }
      }
      const expected = summary.get();
      const memory = diffRows(...rows, config);
      const stream = await diffSorted(scans[0].iterate(0), scans[1].iterate(1), config);
      assert.deepEqual(stream, memory, 'seed ' + seed);
      const spill = await diffUnordered(...rows, { ...config, runRows: 19 });
      assert.deepEqual(spill, memory, 'unordered seed ' + seed);
      for (const key of Object.keys(expected)) {
        assert.equal(memory[key], expected[key], key + ', seed ' + seed);
      }
      assert.equal(memory.matched + memory.changed + memory.leftOnly, rows[0].length);
      assert.equal(memory.matched + memory.changed + memory.rightOnly, rows[1].length);
      const swapped = diffRows(rows[1], rows[0], config);
      assert.equal(swapped.matched, memory.matched);
      assert.equal(swapped.changed, memory.changed);
      assert.equal(swapped.leftOnly, memory.rightOnly);
    }
  } finally {
    db.close();
  }
});
