import { Buffer } from 'node:buffer';
import {
  convertTime,
  formatDecimal,
  formatTimestamp,
  fromSignedBytes,
  int64,
  parseDecimal,
  parseTimestamp,
  signedBytes,
  type Unit,
} from './numeric.js';
import { coefficient, protoFloat } from './token.js';
import { checkFormat, type Format } from './formats.js';
import { checkScale, places } from './logical.js';
import { payloadSchema } from './schema.js';
export * from './numeric.js';
export { contractColumns, type ContractProjection } from './contract.js';

export type Kind =
  | 'int32'
  | 'int64'
  | 'uint64'
  | 'float64'
  | 'bool'
  | 'string'
  | 'bytes'
  | { readonly kind: 'decimal'; readonly precision: number; readonly scale: number }
  | { readonly kind: 'timestamp'; readonly unit: Unit };
export interface Column {
  readonly name: string;
  readonly type: Kind;
  readonly nullable?: boolean;
}
export type { Format } from './formats.js';
export type Row = Readonly<Record<string, unknown>>;
type Scalar<T extends Kind> = T extends 'string'
  ? string
  : T extends 'bool'
    ? boolean
    : T extends 'int32' | 'float64'
      ? number
      : T extends 'bytes'
        ? Uint8Array
        : bigint;
type Nullable<F extends Column> = 'nullable' extends keyof F
  ? true extends F['nullable']
    ? null
    : never
  : never;
type Encoded<T extends Kind, To extends Format> = To extends 'native'
  ? Scalar<T>
  : T extends 'bytes'
    ? To extends 'json' | 'protojson'
      ? string
      : Uint8Array
    : T extends { kind: 'decimal' }
      ? To extends 'avro'
        ? Uint8Array
        : string
      : T extends 'int64' | 'uint64' | { kind: 'timestamp' }
        ? To extends 'avro'
          ? bigint
          : string
        : Scalar<T>;

/** Column names and values in the requested representation, including nullable fields. */
export type RecordOf<C extends readonly Column[], To extends Format = 'native'> = {
  [F in C[number] as F['name']]: Encoded<F['type'], To> | Nullable<F>;
};
const primitives = new Set(['int32', 'int64', 'uint64', 'float64', 'bool', 'string', 'bytes']);
const avroName = /^[A-Za-z_][A-Za-z0-9_]*$/;

function bytes(input: unknown): Uint8Array {
  if (input instanceof Uint8Array) {
    return Buffer.isBuffer(input) ? new Uint8Array(input.buffer, input.byteOffset, input.byteLength) : input;
  }
  if (typeof input !== 'string' || !/^[A-Za-z0-9+/_-]*={0,2}$/.test(input)) {
    throw new TypeError('Expected base64');
  }
  const raw = Buffer.from(input, 'base64');
  const canonical = raw.toString('base64');
  const source = input.replaceAll('-', '+').replaceAll('_', '/');
  if (source !== canonical && source !== canonical.replace(/=+$/, '')) {
    throw new TypeError('Invalid base64');
  }
  return new Uint8Array(raw);
}

function convert(input: unknown, type: Kind, from: Format, to: Format): unknown {
  const json = to === 'json' || to === 'protojson';
  switch (type) {
    case 'int32':
      if (typeof input === 'string' && from === 'protojson') {
        input = Number(coefficient(input));
      }
      if (typeof input === 'string' && from === 'sql') {
        input = Number(int64(input));
      }
      if (
        typeof input !== 'number' ||
        !Number.isInteger(input) ||
        input < -2147483648 ||
        input > 2147483647
      ) {
        throw new RangeError('Expected a signed int32');
      }
      return input;
    case 'int64':
    case 'uint64': {
      if (type === 'uint64' && (from === 'avro' || to === 'avro')) {
        throw new TypeError('Avro long requires signed integers');
      }
      if (from === 'protojson' && typeof input === 'string') {
        input = coefficient(input);
      }
      const n = int64(input as bigint, type === 'uint64');
      return json || to === 'sql' ? String(n) : n;
    }
    case 'float64':
      if (typeof input === 'string' && from === 'protojson') {
        input = protoFloat(input);
      }
      if (typeof input !== 'number' || !Number.isFinite(input)) {
        throw new TypeError('Expected a finite number');
      }
      return input;
    case 'string':
      if (typeof input !== 'string' || !input.isWellFormed()) {
        throw new TypeError('Expected well-formed Unicode');
      }
      return input;
    case 'bool':
      if (typeof input !== 'boolean') {
        throw new TypeError('Expected a boolean');
      }
      return input;
    case 'bytes': {
      if (typeof input === 'string' && from !== 'json' && from !== 'protojson') {
        throw new TypeError('Expected bytes');
      }
      const value = bytes(input);
      return json ? Buffer.from(value).toString('base64') : value;
    }
  }
  if (type.kind === 'decimal') {
    const n =
      from === 'avro'
        ? fromSignedBytes(input as Uint8Array)
        : typeof input === 'string' && from !== 'native'
          ? parseDecimal(input, type.scale, type.precision)
          : (input as bigint);
    const text = formatDecimal(n, type.scale, type.precision);
    if (to === 'avro') {
      return signedBytes(n);
    }
    return to === 'native' ? n : text;
  }
  if (from === 'json' && typeof input !== 'string') {
    throw new TypeError('Expected an RFC 3339 timestamp string');
  }
  if (from === 'protojson' && (typeof input !== 'string' || input.startsWith('0000-'))) {
    throw new TypeError('Expected a ProtoJSON timestamp in years 0001 through 9999');
  }
  const wireUnit = type.unit === 's' ? 'ms' : type.unit;
  const ticks =
    typeof input === 'string' && from !== 'avro' && from !== 'native'
      ? parseTimestamp(input, type.unit)
      : int64(convertTime(int64(input as bigint), from === 'avro' ? wireUnit : type.unit, type.unit));
  if (from === 'protojson' && formatTimestamp(ticks, type.unit).startsWith('0000-')) {
    throw new RangeError('ProtoJSON timestamps start at year 0001 UTC');
  }
  if (to === 'avro') {
    return int64(convertTime(ticks, type.unit, wireUnit));
  }
  if (to === 'native') {
    return ticks;
  }
  const time = formatTimestamp(ticks, type.unit);
  if (to !== 'protojson') {
    return time;
  }
  if (time.startsWith('0000-')) {
    throw new RangeError('ProtoJSON timestamps start at year 0001');
  }
  return time.replace(/(?:000){1,3}Z$/, 'Z').replace(/\.Z$/, 'Z');
}

function avroType(type: Kind) {
  if (typeof type === 'string') {
    if (type === 'uint64') {
      throw new TypeError('Avro long requires signed integers');
    }
    return {
      int32: 'int',
      int64: 'long',
      float64: 'double',
      bool: 'boolean',
      string: 'string',
      bytes: 'bytes',
    }[type];
  }
  if (type.kind === 'decimal') {
    return { type: 'bytes', logicalType: 'decimal', precision: type.precision, scale: type.scale };
  }
  return {
    type: 'long',
    logicalType: 'timestamp-' + { s: 'millis', ms: 'millis', us: 'micros', ns: 'nanos' }[type.unit],
  };
}

function checkedColumn(column: Column) {
  const field = { ...column };
  if (typeof field.type === 'object') {
    field.type = Object.freeze({ ...field.type });
  }
  const { name, nullable, type } = field;
  if (typeof name !== 'string' || !name || !name.isWellFormed()) {
    throw new TypeError('Expected a column name');
  }
  if (nullable !== undefined && typeof nullable !== 'boolean') {
    throw new TypeError(name + ': expected a boolean nullable flag');
  }
  try {
    if (typeof type === 'string') {
      if (!primitives.has(type)) {
        throw new TypeError('Unknown type');
      }
    } else if (type?.kind === 'decimal') {
      checkScale(type.scale, type.precision);
    } else if (type?.kind === 'timestamp') {
      places(type.unit);
    } else {
      throw new TypeError('Unknown logical type');
    }
  } catch (cause) {
    const ErrorType = cause instanceof RangeError ? RangeError : TypeError;
    throw new ErrorType(name + ': ' + (cause as Error).message, { cause });
  }
  return Object.freeze(field);
}

export function defineRecord<const C extends readonly Column[]>(columns: C) {
  const fields = columns.map(checkedColumn);
  const names = new Set(fields.map((field) => field.name));
  if (!fields.length || names.size !== fields.length) {
    throw new TypeError('Expected distinct columns');
  }
  const template = Object.fromEntries(fields.map((field) => [field.name, null]));
  function transcode<To extends Format>(input: Row, from: Format, to: To): RecordOf<C, To>;
  function transcode(input: Row, from: Format, to: Format): Record<string, unknown> {
    checkFormat(from);
    checkFormat(to);
    if (!input || typeof input !== 'object' || Array.isArray(input)) {
      throw new TypeError('Expected a record');
    }
    for (const key of Object.keys(input)) {
      if (!names.has(key)) throw new TypeError('Unknown column ' + key);
    }
    const output: Record<string, unknown> = { ...template };
    for (const { name, type, nullable } of fields) {
      const value = Object.hasOwn(input, name) ? input[name] : undefined;
      if (value == null) {
        if (!nullable) {
          throw new TypeError('Required column ' + name);
        }
        continue;
      }
      try {
        output[name] = convert(value, type, from, to);
      } catch (cause) {
        throw new TypeError(name + ': ' + (cause as Error).message, { cause });
      }
    }
    return output;
  }
  function decode(input: Row, from: Format = 'json'): RecordOf<C> {
    return transcode(input, from, 'native');
  }
  function encode(input: RecordOf<C>, to?: undefined): RecordOf<C, 'json'>;
  function encode<To extends Format>(input: RecordOf<C>, to: To): RecordOf<C, To>;
  function encode(input: RecordOf<C>, to?: Format): RecordOf<C, Format>;
  function encode(input: RecordOf<C>, to: Format = 'json') {
    return transcode(input, 'native', to);
  }
  const types = new Map(fields.map((field) => [field.name, field.type]));
  function parse(text: string, format: 'json' | 'protojson' = 'json'): RecordOf<C> {
    const value = JSON.parse(text, (key, input: unknown, context?: { source?: string }) => {
      if (typeof input !== 'number') {
        return input;
      }
      const type = types.get(key);
      if (type === 'float64') {
        return input;
      }
      const token = context?.source;
      if (token === undefined) {
        throw new Error('Expected JSON source tokens from Node 22.18 or newer');
      }
      try {
        if (type === 'int64' || type === 'uint64') {
          return coefficient(token);
        }
        if (type === 'int32') {
          return Number(coefficient(token));
        }
        if (typeof type === 'object' && type.kind === 'decimal') {
          return coefficient(token, type.scale, type.precision);
        }
        return input;
      } catch (cause) {
        throw new TypeError(key + ': ' + (cause as Error).message, { cause });
      }
    });
    return decode(value, format);
  }
  function stringify(input: RecordOf<C>) {
    return JSON.stringify(encode(input));
  }
  function avroSchema(name: string) {
    if (typeof name !== 'string' || ![name, ...names].every((n) => avroName.test(n))) {
      throw new TypeError('Expected Avro names');
    }
    return {
      type: 'record',
      name,
      fields: fields.map(({ name, type, nullable }) => {
        const physical = avroType(type);
        return nullable ? { name, type: ['null', physical], default: null } : { name, type: physical };
      }),
    };
  }
  function jsonSchema() {
    return payloadSchema(fields);
  }
  return {
    columns: Object.freeze(fields),
    decode,
    encode,
    transcode,
    parse,
    stringify,
    avroSchema,
    jsonSchema,
  };
}
