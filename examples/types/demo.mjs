// After building, run `node examples/types/demo.mjs` from the repository root.

import assert from 'node:assert/strict';
import { compileAvroDatum } from 'avro-type';
import { tableFromIPC, tableToIPC } from 'arrow-typescript';
import { arrowRecord } from 'lakeflow/types/arrow';

const payment = arrowRecord([
  { name: 'id', type: 'int64' },
  { name: 'amount', type: { kind: 'decimal', precision: 24, scale: 4 } },
  { name: 'at', type: { kind: 'timestamp', unit: 'us' } },
  { name: 'receipt', type: 'bytes', nullable: true },
]);

// Pass the original text to the parser so it can read each numeric token exactly.
const payments = [
  payment.parse('{"id":9007199254740993,"amount":-12.3400,"at":"1970-01-01T00:59:59.999999+01:00"}'),
  payment.parse(
    '{"id":"9007199254740994","amount":9007199254740993.0001,"at":"2026-02-03T12:00:00.120Z","receipt":"/wI="}',
  ),
];
assert.equal(payments[0].id, 9007199254740993n);
assert.equal(payments[0].at, -1n);
assert.equal(payments[1].amount, 90071992547409930001n);

const codec = compileAvroDatum(payment.avroSchema('Payment'));
const packets = payments.map((row) => codec.encode(payment.encode(row, 'avro')));
const decoded = packets.map((packet) => payment.decode(codec.decode(packet), 'avro'));
const stream = tableToIPC(payment.table(decoded), 'stream');
const restored = [...payment.rows(tableFromIPC(stream))];
assert.deepEqual(restored, payments);

for (const row of restored) {
  const sql = payment.encode(row, 'sql');
  const proto = payment.transcode(sql, 'sql', 'protojson');
  assert.deepEqual(payment.decode(proto, 'protojson'), row);
  console.log(JSON.stringify(proto));
}
