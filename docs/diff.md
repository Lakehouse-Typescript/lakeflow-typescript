# Comparison guide

[LakeFlow modules](../README.md#modules) · [CLI](../README.md#command-line) · [Examples](../examples/diff)

[Choose inputs](#choose-inputs) · [Match rows exactly](#match-rows-exactly) · [Bound memory for unordered tables](#bound-memory-for-unordered-tables) · [Exchange Arrow data](#exchange-arrow-data) · [CLI and checks](#cli-and-checks)

## Choose inputs

`diffRows(left, right, options)` accepts unordered synchronous iterables of records. It sorts private row descriptors and preserves the input order. The in-memory mode stores both prepared inputs.

`await diffSorted(left, right, options)` accepts ascending synchronous or asynchronous iterables. Bring the same key ordering to both sides, for example by querying `ORDER BY tenant, id`. It checks monotonicity, reads through the end of both inputs and closes active iterators on early failure. The merge retains one equal-key group and one lookahead row per side, plus bounded examples. The group cap bounds row counts. Individual values and input batches contribute their own byte sizes.

`await diffUnordered(left, right, options)` accepts unordered synchronous or asynchronous scans. It reads the left input first, then the right. Use it for files with different row orders, parallel writers and partitioned tables. Short comparisons stay in memory.

| Option | Meaning |
| --- | --- |
| `keys` | A nonempty ordered list of distinct key fields. Each row supplies every key. |
| `columns` | Compare selected top-level payload fields. Omit to include all enumerable own fields. Keys always determine grouping. |
| `schema` | Explicit field normalization for exact integers and decimals. |
| `numericMode` | `exact` by default. Choose `float64` for typed IEEE floating-point values, including values inside maps and arrays. |
| `runRows` | Rows per in-memory sort run for `diffUnordered`, default 8,192 across both sides. |
| `temporaryDirectory` | Existing parent directory for private sort runs, defaulting to the OS temporary directory. |
| `maxSamples` | Sample cap across all difference types, default 20. Zero returns totals only. |
| `maxGroupRows` | Cap per key and per side for either streaming mode, default 65,536 rows. Larger groups raise a range error. |
| `nulls` | `first` by default, or `last`. |
| `signal` | An AbortSignal checked while consuming rows. `diffSorted` also yields to the event loop every 2,048 rows per input so scheduled cancellations can run. Connect the signal to the underlying driver for cancellation during I/O. |

Key order is lexicographic by field. Nulls sort as configured. Other values sort by type, starting with boolean, number, bigint, text, date, bytes and structured data. Text uses binary UTF-8 ordering. Numbers and bigints each use numeric order. Dates sort by milliseconds since the epoch. Bytes compare lexicographically. Structured keys use a canonical tagged encoding. Use `schema` to put different representations on the same numeric scale before sorting.

## Match rows exactly

For each key, identical rows cancel one for one. Remaining rows pair in canonical payload order. Each such pair counts as a change. Excess rows count as left-only or right-only. This provides deterministic pairing for duplicated keys where source order differs. A change sample reports the top-level names that differ. Use additional key columns to pair distinct business entities explicitly.

```text
leftRows  = matched + changed + leftOnly
rightRows = matched + changed + rightOnly
```

`leftDuplicates` and `rightDuplicates` count extra rows sharing a key, independently of the match outcome. `equal` covers the full comparison even when `maxSamples` is zero. Samples store original records and a normalized key.

For wide rows, set `maxSamples: 0` and select the columns you need. All three comparison modes keep the key ordering data and encoded payload and skip storing original rows for samples. With a positive limit, `diffSorted` stops copying new rows once it has enough samples. It still checks ordering and group sizes and counts every difference.

- Records compare by field name, arrays by position and maps by entry content. Key order inside records and maps is immaterial.
- Missing fields, present undefined values, explicit nulls and holes in arrays are distinct.
- Buffer and Uint8Array compare by their visible bytes. Date objects compare by timestamp. Exact string contents, including a leading U+FEFF, remain significant.
- Use finite numbers and bigint for whole values outside JavaScript's safe integer range. By default strings, numbers and bigints are different types. Explicit `'integer'` normalization accepts safe integer numbers, bigint and signed decimal integer strings.
- A decimal rule of `{ kind: 'decimal', scale: 2, precision: 18 }` equates `123n` with `'1.23'`. Bigints are unscaled Arrow coefficients. Decimal strings can include trailing zeroes. The rule enforces exact scale and precision before matching. Precision defaults to 76. Use decimal text for business amounts that originate in JSON.

## Bound memory for unordered tables

```ts
import { diffUnordered } from 'lakeflow/diff'
import { openMirrorPair, scanMirrorPair } from 'xtable-typescript'

const pair = await openMirrorPair({ delta: '/lake/orders', iceberg: '/lake/orders/_iceberg' })
const scans = scanMirrorPair(pair, { columns: ['id', 'day', 'amount'] })
const result = await diffUnordered(scans.delta, scans.iceberg, {
  keys: ['id'], runRows: 4096, maxGroupRows: 1000, numericMode: 'float64',
})
console.log(scans.pin, result.equal, result.samples)
```

The [XTable example](https://github.com/Lakehouse-Typescript/xtable-typescript/blob/main/docs/compare.mjs) checks a saved publication and the latest one after a delete. Include the comparison keys in the projection.

Choose `runRows` for the width of your rows and `maxGroupRows` for repeated keys. Memory holds a sort run, pages from up to 16 runs during a merge, the current duplicate group and the requested samples. These limits count rows. Wide payloads benefit from smaller runs and projections at the reader. Stable merges keep equivalent copies in input order.

Allow temporary disk space for the prepared rows, including the full original rows for samples, and a second copy during merging. Use serializable records such as plain objects, maps, arrays, dates and binary cells. Set `maxSamples: 0` for totals only. A private directory under `temporaryDirectory` holds the runs for one invocation. Completion, errors and cancellation remove that directory. Set the parent to a managed scratch volume for long jobs.

Each merge checks the byte length of each temporary file and the row count of each page. If a file loses or gains a page, the comparison fails and removes its temporary files. Changes that preserve both file size and row counts can pass these checks.

Use `numericMode: 'float64'` when the source schema declares floating-point data. It compares every NaN as equal, sorts NaN after positive infinity and distinguishes negative zero from positive zero. Use bigint or an explicit integer rule for exact identifiers. The default `exact` mode checks that integer-valued numbers fit the safe range.

## Exchange Arrow data

`rowsFromBatches` uses field names and column getters, so the producer owns Arrow decoding. Each batch supplies a schema, a row count and either a columns array or `getChildAt`. The adapter validates distinct field names, column lengths, field order and a declared table row count. The producer validates logical types. A stream can cross batch boundaries inside a duplicate group. Samples copy each binary cell's visible bytes, including shared views inside arrays, maps and records. Drivers can reuse their buffers on the next read. Set `maxSamples: 0` to compare totals and skip row snapshots. Finishing or closing the adapter releases the active iterator.

## CLI and checks

Use `--run-rows 8192` for unordered files or `--sorted` for presorted files. Run `lakeflow diff compare LEFT RIGHT --keys id` to read UTF-8 JSON Lines from two paths. Use `--keys tenant,id` and optional `--columns amount,note`. Repeat `--integer id` or `--decimal amount:2:18` for additional fields. `--sorted` consumes ordered files as streams, with optional `--group-limit` and `--nulls-last`. `--limit` controls examples.

The CLI reads JSON numbers in `--decimal` fields as exact amounts, including exponent notation. With `--decimal amount:2`, the number `123` equals `"123.00"` and `1.23e0` equals `"1.23"`. Samples show these amounts as decimal text. The TypeScript API still accepts unscaled bigint coefficients, so `123n` represents `"1.23"` at scale 2.

Use plain integer tokens or integer strings for wide IDs. The CLI loads plain wide integers as bigint and prints them as decimal strings. The `--integer` rule rejects fractional input even when converting it to a JavaScript number would round it to a whole number. Rules apply only to top-level keys and compared columns.

Exit status is 0 for equality, 1 for differences and 2 for invalid inputs. The local SQL oracle in [test/oracle.test.mjs](../test/diff/oracle.test.mjs) counts copies with grouped SQL aggregates, independently of the merge implementation.

This independent implementation draws on [Datafold data-diff](https://github.com/datafold/data-diff) for cross-database comparison and the [Arrow columnar format](https://arrow.apache.org/docs/format/Columnar.html) for typed exchange.
