# Choosing a representation

[LakeFlow modules](../README.md#modules) · [CLI](../README.md#command-line) · [Examples](../examples/types)

[Start with the original value](#start-with-the-original-value) · [Publish a contract as JSON and Arrow](#publish-a-contract-as-json-and-arrow) · [Field mappings](#field-mappings) · [Exchange data](#exchange-data) · [Verify interoperability](#verify-interoperability)

## Start with the original value

| Input | Method | Result |
| --- | --- | --- |
| JSON or ProtoJSON text | `record.parse(text, 'json')` or `record.parse(text, 'protojson')` | Typed native row |
| Object from a driver or decoder | `record.decode(object, 'sql')` | Typed native row |
| Native row | `record.encode(row, 'protojson')` | Plain object |
| Native row | `record.stringify(row)` | JSON text |
| Object moving between systems | `record.transcode(object, 'sql', 'avro')` | Avro datum |

`json` is the default for `parse`, `decode` and `encode`. Each schema describes a flat record with distinct column names. Required fields must be present. A field marked `nullable: true` becomes `null` when omitted. The record checks every input key and identifies the column when a conversion fails.

For text, `parse` reads the original integer and decimal tokens before JavaScript rounding can affect the result. Both `12.3e-2` and `"0.123"` become `123n` at scale 3. For an already decoded object, send exact amounts as decimal strings. A JavaScript `bigint` in a decimal field represents the **unscaled coefficient**.

```ts
import { defineRecord, type RecordOf } from 'lakeflow/types'

const columns = [
  { name: 'id', type: 'int64' },
  { name: 'amount', type: { kind: 'decimal', precision: 24, scale: 3 } },
] as const
type Payment = RecordOf<typeof columns>
const payment = defineRecord(columns)
const row: Payment = payment.decode({ id: '9007199254740993', amount: '0.123' })
console.log(row.amount) // 123n
```

## Publish a contract as JSON and Arrow

Project a flat Open Data Contract with `data-contracts-typescript`. Use `BIGINT` for a signed 64-bit ID, `INT` for a 32-bit revision, `DECIMAL(26,4)` for a fixed-scale amount and `TIMESTAMPTZ` for a UTC timestamp in microseconds. An explicit `{ object: 'payments' }` selects one table from a contract with several objects.

```ts
import { readFileSync } from 'node:fs'
import { parseContract, toArrow, toIceberg } from 'data-contracts-typescript'
import { contractColumns, defineRecord } from 'lakeflow/types'
import { arrowContract } from 'lakeflow/types/arrow'

const contract = parseContract(readFileSync('payments.odcs.yaml', 'utf8'))
const options = { object: 'payments' }
const payment = defineRecord(contractColumns(toIceberg(contract, options)))
const payload = payment.jsonSchema()
const payments = arrowContract(toArrow(contract, options))
const row = payment.decode({
  id: '9007199254740993',
  amount: '-12.3400',
  observed: '1969-12-31T23:59:59.999999Z',
})
const batch = payments.table([row])
```

`contractColumns` reads physical names and nullability from either projection. It supports booleans, strings, binary data, 32-bit and 64-bit signed integers, Arrow unsigned 64-bit integers, doubles, fixed-scale decimals and UTC timestamps. Iceberg `timestamptz_ns` selects nanoseconds. `arrowContract` also keeps Arrow schema metadata and field IDs, so the table and the contract share the same IPC layout. A projection loaded at runtime gives each field the union of possible native values. Literal `defineRecord` columns give TypeScript each field's specific type.

Place `payload` directly in an AsyncAPI message or under the `data` property of a CloudEvents schema. The JSON Schema describes `payment.encode(row)` with exact integer ranges, fixed decimal scale and UTC timestamps at the chosen precision. Nullable fields accept `null` or omission. Each call to `jsonSchema()` creates a fresh object for adding application rules such as a minimum revision. Keep `payment.decode` on the receiving side for calendar and tick range checks.

With `data-contracts-typescript` and `asyncapi-typescript` available, run `node examples/types/contract.mjs` after the build. The [example](../examples/types/contract.mjs) sends a 26-digit amount through a pair of AsyncAPI operations and checks the integer limit and decimal scale.

## Field mappings

| Column | Native value | JSON and SQL output |
| --- | --- | --- |
| `int32`, `float64` | Signed 32-bit integer or finite double | Number |
| `int64`, `uint64` | Range-checked `bigint` | Base-10 string |
| `decimal` | Signed `bigint` coefficient | Fixed-scale string |
| `timestamp` | Signed 64-bit Unix ticks | UTC string with the declared precision |
| `bytes` | `Uint8Array` | Padded Base64 for JSON, bytes for SQL |
| `bool`, `string` | Boolean or well-formed Unicode string | Same value |

Bind SQL output using your driver's parameter API. For SQL reads, configure the driver to return exact integer and decimal text and timestamp strings with offsets.

Decimal columns require both `precision` (1 to 76 digits) and `scale` (zero through precision). The standalone `parseDecimal` and `formatDecimal` helpers default to 76 digits when you omit precision. Extra trailing zeros are accepted when the value fits exactly.

Timestamps use `s`, `ms`, `us` or `ns`. Supply an RFC 3339 timestamp with an explicit offset and up to nine fractional digits. A conversion to a coarser unit must divide evenly.

```js
import { parseDecimal, formatDecimal, parseTimestamp, convertTime } from 'lakeflow/types'

const cents = parseDecimal('19.9900', 2, 8)
console.log(formatDecimal(cents * 3n, 2, 8)) // 59.97
const micros = parseTimestamp('1969-12-31T23:59:59.999999Z', 'us')
console.log(convertTime(micros, 'us', 'ns')) // -1000n
```

For general JSON documents, `parseExactJson` reads wide integer tokens as `bigint` and safe integers as numbers. `stringifyExactJson` emits `bigint` as unquoted integer tokens. Use the record parser for exact decimal quantities and typed floating-point fields.

## Exchange data

**ProtoJSON.** The [ProtoJSON](https://protobuf.dev/programming-guides/json/) adapter handles scalar values under your chosen field names. It accepts quoted numeric forms, including integral exponents, finite doubles and either standard or URL-safe Base64 with optional padding. It emits UTC [Timestamp](https://protobuf.dev/reference/protobuf/google.protobuf/#timestamp) strings in years 0001 through 9999 with 0, 3, 6 or 9 fractional digits. Map decimals to Protobuf string fields. Message descriptors, field naming and presence rules stay with your Protobuf codec.

**Avro.** `record.avroSchema('Payment')` creates a record schema using [Avro logical types](https://avro.apache.org/docs/1.12.0/specification/#logical-types). Use Avro identifiers for record and field names. Choose signed `int64` for Avro `long`. Nullable fields use a null-first union with a null default. `encode(row, 'avro')` emits physical values for a binary codec, including signed big-endian decimal bytes and integer timestamp ticks. Seconds travel as milliseconds. Other units use the corresponding millisecond, microsecond or nanosecond logical type.

**Arrow.** Install the optional peer `arrow-typescript` for [Arrow IPC](https://arrow.apache.org/docs/format/Columnar.html). Reuse the payment schema and row above.

```ts
import { arrowRecord } from 'lakeflow/types/arrow'
import { tableFromIPC, tableToIPC } from 'arrow-typescript'

const payments = arrowRecord(columns)
const file = tableToIPC(payments.table([row]), 'file')
const table = tableFromIPC(file)
for (const item of payments.rows(table)) console.log(item.id)
for (const payload of payments.encodeRows(table)) console.log(JSON.stringify(payload))
```

`arrowRecord` adds `schema`, `table(iterable)` and `rows(tableOrBatch)` to the record API. The reader checks the Arrow schema before yielding rows. Decimal precision up to 38 uses Decimal128. Precision 39 through 76 uses Decimal256. Timestamp fields retain the requested unit and use the UTC timezone.

Use `encodeRows(tableOrBatch, format)` on either `arrowRecord` or `arrowContract` to stream payloads as you publish them. Each row goes directly from Arrow values to JSON by default. Choose `'protojson'`, `'avro'` or `'sql'` for the matching wire values. The iterator checks the schema at the start and validates each row as you read it.

### Stream rows into Arrow

Use `payments.batches(rows, batchSize)` with a synchronous or asynchronous source of native rows. It returns a matching sync or async iterator of Arrow record batches. Both work directly with `writeIPCStream`. For example, reuse `payments` and `row` from above and replace `[row]` with a database cursor for a large export.

```js
import { createWriteStream } from 'node:fs'
import { pipeline } from 'node:stream/promises'
import { writeIPCStream } from 'arrow-typescript'

const batches = payments.batches([row], 4096)
await pipeline(writeIPCStream(payments.schema, batches), createWriteStream('payments.arrows'))
```

The default batch size is 4,096 rows. Choose a positive integer up to 2,147,483,647. This limits the row count, so use smaller batches for large strings or binary values. An empty source finishes immediately. The iterator reads only enough rows for the current batch and closes the source on early exit. A row validation error stops the stream before its batch is emitted. Earlier batches may already have reached the destination.

Use `table(rows)` when you need the whole result in memory as one batch.

## Verify interoperability

Run `npm test` for the TypeScript build and local tests. The optional reference suite exchanges 1,011 deterministic records with PyArrow, fastavro and Google's Protobuf implementation. It checks IDs at both 64-bit boundaries, signed decimals, nullable values, pre-epoch timestamps and multi-batch IPC.

```sh
venv="$(mktemp -d)"
python3 -m venv "$venv"
"$venv/bin/python" -m pip install pyarrow fastavro protobuf
PYTHON="$venv/bin/python" npm run test:reference
```
