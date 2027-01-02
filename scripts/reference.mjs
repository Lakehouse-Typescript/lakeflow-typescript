// Run after npm run build with pyarrow, fastavro and protobuf in PYTHON.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { Table, tableFromIPC, tableToIPC } from 'arrow-typescript';
import { compileAvroDatum } from 'avro-type';
import { arrowRecord } from 'lakeflow/types/arrow';

const units = ['s', 'ms', 'us', 'ns'];
const columns = [
  { name: 'id', type: 'int64' },
  { name: 'cost', type: { kind: 'decimal', precision: 38, scale: 7 } },
  { name: 'wide', type: { kind: 'decimal', precision: 76, scale: 26 }, nullable: true },
  { name: 'raw', type: 'bytes' },
  { name: 'label', type: 'string', nullable: true },
  ...units.map((name) => ({ name, type: { kind: 'timestamp', unit: name } })),
];
const record = arrowRecord(columns);
const schema = record.avroSchema('Observation');
const codec = compileAvroDatum(schema);
const unsigned = arrowRecord([{ name: 'id', type: 'uint64' }]);
const max = (1n << 63n) - 1n;
const edge = [-max - 1n, -9007199254740993n, -129n, -128n, -1n, 0n, 1n, 127n, 128n, 9007199254740993n, max];

let seed = 31337n;
function word() {
  seed = BigInt.asUintN(64, seed * 6364136223846793005n + 1442695040888963407n);
  return seed;
}
for (let i = 0; i < 1000; i++) {
  edge.push(BigInt.asIntN(64, word()));
}
function coeff(digits) {
  const x = (word() << 192n) | (word() << 128n) | (word() << 64n) | word();
  const y = x % 10n ** BigInt(digits);
  return word() % 2n ? y : -y;
}
const rows = edge.map((id, i) => ({
  id,
  cost: i === 0 ? 1n - 10n ** 38n : i === edge.length - 1 ? 10n ** 38n - 1n : coeff(38),
  wide: i % 3 === 0 ? null : coeff(76),
  raw: i % 2 ? Uint8Array.of(0, 255, i) : new Uint8Array(),
  label: i % 2 ? '\uFEFF雪\0' : null,
  s: BigInt(i - 5),
  ms: BigInt(i - 5) * 1001n,
  us:
    i === 0
      ? -62135596800000000n
      : i === edge.length - 1
        ? 253402300799999999n
        : (word() % 315537897600000000n) - 62135596800000000n,
  ns: id,
}));
const ids = edge.map((n) => ({ id: n + max + 1n }));
const base64 = (bytes) => Buffer.from(bytes).toString('base64');
const bytes = (text) => Buffer.from(text, 'base64');
const table = new Table(record.schema, [...record.batches(rows, 128)]);
const input = {
  schema,
  ipc: base64(tableToIPC(table, 'file')),
  unsigned: base64(tableToIPC(unsigned.table(ids), 'stream')),
  avro: Array.from(record.encodeRows(table, 'avro'), (row) => base64(codec.encode(row))),
  proto: [...record.encodeRows(table, 'protojson')],
  unsignedProto: ids.map((row) => unsigned.encode(row, 'protojson').id),
  values: rows.map((row) => ({ ...row, raw: base64(row.raw) })),
};
const result = JSON.parse(
  execFileSync(process.env.PYTHON ?? 'python3', [fileURLToPath(new URL('./reference.py', import.meta.url))], {
    maxBuffer: 16 * 1024 ** 2,
    input: JSON.stringify(input, (_, value) => (typeof value === 'bigint' ? String(value) : value)),
  }),
);
assert.deepEqual([...record.rows(tableFromIPC(bytes(result.ipc)))], rows);
assert.deepEqual(
  result.avro.map((data) => record.decode(codec.decode(bytes(data)), 'avro')),
  rows,
);
assert.deepEqual(
  result.proto.map((row) => record.decode(row, 'protojson')),
  rows,
);
console.log(result.versions);
console.log(`Verified ${rows.length} records through Arrow IPC, Avro and ProtoJSON in both directions.`);
