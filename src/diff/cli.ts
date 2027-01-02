import { createRequire } from 'node:module';
import { createReadStream } from 'node:fs';
import { parseArgs } from 'node:util';
import {
  diffRows,
  diffSorted,
  diffUnordered,
  type DiffOptions,
  type DiffResult,
  type FieldRule,
  type Row,
} from './index.js';

const help = `Usage: lakeflow diff compare LEFT RIGHT --keys id [options]
       lakeflow diff LEFT RIGHT --keys id [options]

Compare two UTF-8 JSON Lines files and print a JSON report.

  --keys names               Match rows by these comma-separated fields (required)
  --sorted                   Merge already sorted files with bounded memory
  --run-rows N               Spill unordered files in sorted runs of N rows
  --columns names            Compare only these comma-separated fields
  --integer field            Normalize exact integer text, safe numbers and bigint
  --decimal field:scale[:precision]   Compare exact JSON amounts or decimal text
  --limit N                  Keep at most N examples (default 20)
  --group-limit N            Cap rows per merge key per side (default 65536)
  --nulls-last               Expect null keys after other keys
  -h, --help                 Show this help
  --version                  Print the installed version

Example:
  lakeflow diff compare left.ndjson right.ndjson --keys id --decimal amount:2

Repeat --integer and --decimal for multiple columns.
Exit status: 0 equal, 1 different, 2 input error.`;

function jsonNumber(cell: number, source: string): number | bigint {
  if (Number.isSafeInteger(cell)) {
    return cell;
  }
  if (/^-?\d+$/.test(source)) {
    return BigInt(source);
  }
  if (!Number.isFinite(cell) || Number.isInteger(cell)) {
    throw new Error('Use whole integer tokens for large integers');
  }
  return cell;
}

// JSON numbers are amounts, whereas the library treats bigints as unscaled
// coefficients. Keep the token exact until the schema applies its scale.
function exactNumber(cell: number, source: string, rule: FieldRule) {
  if (rule !== 'integer' && !/[eE]/.test(source)) {
    return source;
  }

  const sign = source.startsWith('-') ? '-' : '';
  const [mantissa, exponent = '0'] = source.slice(sign.length).split(/[eE]/);
  const [whole, fraction = ''] = mantissa!.split('.');
  const digits = whole! + fraction;
  const point = whole!.length + Number(exponent);
  if (rule === 'integer') {
    // A nonzero fraction can round to a safe integer, even zero, in JSON.parse.
    if (!Number.isSafeInteger(cell) || /[1-9]/.test(digits.slice(Math.max(0, point)))) {
      throw new TypeError('Expected an exact integer');
    }
    return cell;
  }

  // Bound exponent expansion by the largest supported decimal precision.
  const first = digits.search(/[1-9]/);
  if (first < 0) {
    return '0';
  }
  if (point - first > 76) {
    throw new RangeError('Decimal exceeds precision');
  }
  if (point - first <= -76) {
    throw new RangeError('Decimal would require rounding');
  }
  if (point <= 0) {
    return sign + '0.' + '0'.repeat(-point) + digits;
  }
  if (point >= digits.length) {
    return sign + digits.padEnd(point, '0');
  }
  return sign + digits.slice(0, point) + '.' + digits.slice(point);
}

function parse(line: string, path: string, index: number, rules: ReadonlyMap<string, FieldRule>): Row {
  try {
    // Revivers visit children first. Only the root record's fields get schema
    // rules, so defer same-named numbers until we know their parent.
    const pending: {
      parent: Record<string, unknown>;
      key: string;
      cell: number;
      source: string;
      rule: FieldRule;
    }[] = [];
    const value: unknown = JSON.parse(
      line,
      function (this: Record<string, unknown>, key: string, cell: unknown, context?: { source?: string }) {
        if (typeof cell !== 'number') {
          return cell;
        }
        if (!context?.source) {
          throw new Error('Exact JSON numbers require Node.js 22.18 or later');
        }
        const rule = rules.get(key);
        if (!rule || (rule === 'integer' && /^-?\d+$/.test(context.source))) {
          return jsonNumber(cell, context.source);
        }
        pending.push({ parent: this, key, cell, source: context.source, rule });
        return cell;
      },
    );
    if (!value || typeof value !== 'object' || Array.isArray(value)) {
      throw new TypeError('Expected one JSON object per line');
    }
    for (const { parent, key, cell, source, rule } of pending) {
      parent[key] = parent === value ? exactNumber(cell, source, rule) : jsonNumber(cell, source);
    }
    return value as Row;
  } catch (cause) {
    const details = cause instanceof Error ? cause.message : String(cause);
    throw new Error(path + ':' + index + ': ' + details, { cause });
  }
}

async function* readRows(path: string, rules: ReadonlyMap<string, FieldRule>): AsyncGenerator<Row> {
  const input = createReadStream(path);
  const decoder = new TextDecoder('utf-8', { fatal: true });
  let index = 0;
  let partial = '';
  try {
    for await (const chunk of input) {
      const text = partial + decoder.decode(chunk, { stream: true });
      let start = 0;
      for (let end = text.indexOf('\n'); end >= 0; end = text.indexOf('\n', start)) {
        index++;
        const line = text.slice(start, end);
        if (line.trim()) {
          yield parse(line, path, index, rules);
        }
        start = end + 1;
      }
      partial = text.slice(start);
    }
    const last = partial + decoder.decode();
    if (last.trim()) {
      yield parse(last, path, index + 1, rules);
    }
  } finally {
    input.destroy();
  }
}

function integer(value: string | undefined, fallback: number): number {
  if (value === undefined) {
    return fallback;
  }
  if (!/^\d+$/.test(value)) {
    throw new RangeError('Expected a nonnegative integer');
  }
  return Number(value);
}

async function collect(rows: AsyncIterable<Row>): Promise<Row[]> {
  const result: Row[] = [];
  for await (const row of rows) {
    result.push(row);
  }
  return result;
}

async function main(args: string[]) {
  if (args.length === 1 && args[0] === '--version') {
    const { version } = createRequire(import.meta.url)('../../package.json') as { version: string };
    console.log(version);
    return;
  }
  if (args[0] === 'compare') {
    args.shift();
  }
  const { positionals, values } = parseArgs({
    args,
    allowPositionals: true,
    options: {
      help: { type: 'boolean', short: 'h' },
      'run-rows': { type: 'string' },
      keys: { type: 'string' },
      columns: { type: 'string' },
      sorted: { type: 'boolean' },
      integer: { type: 'string', multiple: true },
      decimal: { type: 'string', multiple: true },
      limit: { type: 'string' },
      'group-limit': { type: 'string' },
      'nulls-last': { type: 'boolean' },
    },
  });
  if (values.help) {
    return console.log(help);
  }
  if (!values.keys || positionals.length !== 2) {
    throw new TypeError(help);
  }
  const runRows = values['run-rows'];
  if (runRows !== undefined && values.sorted) {
    throw new Error('Choose --run-rows or --sorted');
  }
  if (values['group-limit'] !== undefined && !values.sorted && runRows === undefined) {
    throw new Error('Use --group-limit with --sorted or --run-rows');
  }
  const rules = new Map<string, FieldRule>();
  function add(field: string, rule: FieldRule) {
    if (!field || rules.has(field)) {
      throw new Error('Expected one rule per named field');
    }
    rules.set(field, rule);
  }
  for (const field of values.integer ?? []) {
    add(field, 'integer');
  }
  for (const rule of values.decimal ?? []) {
    const parts = rule.split(':');
    if (parts.length < 2 || parts.length > 3) {
      throw new Error('Use --decimal field:scale[:precision]');
    }
    add(parts[0]!, { kind: 'decimal', scale: integer(parts[1], 0), precision: integer(parts[2], 76) });
  }
  const options: DiffOptions = {
    keys: values.keys.split(','),
    ...(values.columns === undefined ? {} : { columns: values.columns.split(',') }),
    maxSamples: integer(values.limit, 20),
    maxGroupRows: integer(values['group-limit'], 65536),
    nulls: values['nulls-last'] ? 'last' : 'first',
    schema: Object.fromEntries(rules),
  };
  // Validate the full schema, but only interpret fields used by the comparison.
  const selected = options.columns && new Set([...options.keys, ...options.columns]);
  const active = selected ? new Map([...rules].filter(([field]) => selected.has(field))) : rules;
  const a = readRows(positionals[0]!, active),
    b = readRows(positionals[1]!, active);
  let report: DiffResult;
  if (values.sorted) {
    report = await diffSorted(a, b, options);
  } else if (runRows !== undefined) {
    report = await diffUnordered(a, b, { ...options, runRows: integer(runRows, 0) });
  } else {
    report = diffRows(await collect(a), await collect(b), options);
  }
  console.log(
    JSON.stringify(report, (_, value: unknown) => (typeof value === 'bigint' ? value.toString() : value)),
  );
  if (!report.equal) {
    process.exitCode = 1;
  }
}

export const cli = (args: string[]) =>
  main(args).catch((error: unknown) => {
    console.error(error instanceof Error ? error.message : String(error));
    if (error instanceof Error && 'code' in error && error.code === 'ERR_PARSE_ARGS_UNKNOWN_OPTION') {
      console.error('Run lakeflow diff --help for usage.');
    }
    process.exitCode = 2;
  });
