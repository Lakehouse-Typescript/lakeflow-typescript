import { defineRecord, type Format, type RecordOf } from 'lakeflow/types';

const columns = [
  { name: 'id', type: 'int64' },
  { name: 'amount', type: { kind: 'decimal', precision: 6, scale: 2 } },
  { name: 'bytes', type: 'bytes', nullable: true },
  { name: 'created', type: { kind: 'timestamp', unit: 'ms' } },
] as const;
const codec = defineRecord(columns);

export function encode(row: RecordOf<typeof columns>, format?: Format) {
  const json: RecordOf<typeof columns, 'json'> = codec.encode(row);
  const id: string = json.id;
  const nullable: string | null = json.bytes;
  const decimal: Uint8Array = codec.encode(row, 'avro').amount;
  const instant: bigint = codec.transcode(json, 'json', 'avro').created;
  const amount: string = codec.transcode(json, 'json', 'sql').amount;
  const binary: Uint8Array | null = codec.encode(row, 'sql').bytes;
  const dynamic: string | bigint = codec.encode(row, format).id;
  // @ts-expect-error An encoded record only contains its declared columns.
  void json.missing;
  return { id, nullable, decimal, instant, amount, binary, dynamic };
}
