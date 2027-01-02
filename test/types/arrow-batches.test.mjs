import assert from 'node:assert/strict';
import test from 'node:test';
import { tableFromIPC, writeIPCStream } from 'arrow-typescript';
import { arrowContract, arrowRecord } from 'lakeflow/types/arrow';

const record = arrowRecord([
  { name: 'id', type: 'int64' },
  { name: 'amount', type: { kind: 'decimal', precision: 76, scale: 4 } },
  { name: 'at', type: { kind: 'timestamp', unit: 'ns' } },
  { name: 'raw', type: 'bytes', nullable: true },
]);
const rows = Array.from({ length: 5 }, (_, i) => ({
  id: 9007199254740991n + BigInt(i),
  amount: 1n - 10n ** 76n + BigInt(i),
  at: BigInt(i - 2),
  raw: i === 3 ? null : Uint8Array.of(i),
}));

test('Arrow batches stop at the requested size and close a source on early return', () => {
  let pulled = 0;
  let closed = false;
  function* source() {
    try {
      for (const row of rows) {
        pulled++;
        yield row;
      }
    } finally {
      closed = true;
    }
  }
  const batches = record.batches(source(), 2);
  assert.equal(pulled, 0);
  assert.deepEqual([...record.rows(batches.next().value)], rows.slice(0, 2));
  assert.equal(pulled, 2);
  batches.return();
  assert.equal(closed, true);
  assert.equal(pulled, 2);
});

test('Arrow batches preserve row order without empty batches or extra trailing rows', () => {
  for (const size of [1, 2, 5, 6]) {
    const batches = [...record.batches(rows, size)];
    assert.equal(batches.length, Math.ceil(rows.length / size));
    for (const [i, batch] of batches.entries()) {
      assert.deepEqual([...record.rows(batch)], rows.slice(i * size, (i + 1) * size));
    }
  }
  assert.deepEqual([...record.batches([])], []);
  assert.deepEqual(
    record.table([]).batches.map((b) => b.numRows),
    [0],
  );
  assert.deepEqual(
    record.table(rows).batches.map((b) => b.numRows),
    [rows.length],
  );
});

test('async contract batches carry metadata and snapshot reused bytes through Arrow IPC', async () => {
  const schema = structuredClone(record.schema);
  schema.metadata = { version: '1.2.3' };
  schema.fields[0].metadata = { 'PARQUET:field_id': '42' };
  const contract = arrowContract(schema);
  async function* source() {
    const raw = Buffer.alloc(3).subarray(1, 2);
    for (const [i, row] of rows.entries()) {
      raw[0] = i;
      yield { ...row, raw: row.raw && raw };
    }
  }
  const stream = writeIPCStream(contract.schema, contract.batches(source(), 2));
  const table = tableFromIPC(Buffer.concat(await Array.fromAsync(stream)));
  assert.deepEqual(table.schema, schema);
  assert.deepEqual(
    table.batches.map((b) => b.numRows),
    [2, 2, 1],
  );
  assert.deepEqual([...contract.rows(table)], rows);
});

test('async batches validate only requested rows and close the input after a bad row', async () => {
  let pulled = 0;
  let closed = false;
  async function* source() {
    try {
      for (const row of rows) {
        pulled++;
        yield pulled === 4 ? { ...row, amount: 10n ** 76n } : row;
      }
    } finally {
      closed = true;
    }
  }
  const batches = record.batches(source(), 2);
  assert.equal(pulled, 0);
  assert.deepEqual([...record.rows((await batches.next()).value)], rows.slice(0, 2));
  assert.equal(pulled, 2);
  await assert.rejects(batches.next(), /amount: .*precision/);
  assert.equal(pulled, 4);
  assert.equal(closed, true);
});

test('invalid Arrow batch sizes fail before opening the input', () => {
  const source = {
    [Symbol.iterator]() {
      assert.fail('source was opened');
    },
  };
  for (const size of [0, -1, 1.5, 2 ** 31, NaN, Infinity, '2', null]) {
    assert.throws(() => record.batches(source, size), /batch size/);
  }
});

test('the default size bounds an unending async source and cancellation releases it', async () => {
  const ids = arrowRecord([{ name: 'id', type: 'int64' }]);
  let pulled = 0;
  let closed = false;
  async function* source() {
    try {
      while (true) {
        assert.ok(pulled < 4096, 'read past the first batch');
        yield { id: BigInt(pulled++) };
      }
    } finally {
      closed = true;
    }
  }
  for await (const batch of ids.batches(source())) {
    assert.equal(batch.numRows, 4096);
    assert.equal(batch.get(4095).id, 4095n);
    break;
  }
  assert.equal(pulled, 4096);
  assert.equal(closed, true);
});
