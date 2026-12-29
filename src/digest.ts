import { createHash } from 'node:crypto';

// V8 can encode the same number as an integer or a double depending on previously
// loaded rows. Use a tagged value representation for durable publication tokens.
function encode(value: unknown, ancestors: Set<object>): unknown {
  switch (typeof value) {
    case 'string':
    case 'boolean':
      return value;
    case 'undefined':
      return ['undefined'];
    case 'bigint':
      return ['bigint', String(value)];
    case 'number':
      if (Object.is(value, -0)) {
        return ['number', '-0'];
      }
      return Number.isFinite(value) ? value : ['number', String(value)];
    case 'object':
      return value === null ? null : encodeObject(value, ancestors);
    default:
      throw new TypeError('Unsupported publication value: ' + typeof value);
  }
}

function encodeObject(value: object, ancestors: Set<object>): unknown {
  if (value instanceof Date) {
    const time = value.getTime();
    if (!Number.isFinite(time)) {
      throw new TypeError('Invalid publication date');
    }
    return ['date', time];
  }
  if (value instanceof ArrayBuffer) {
    return ['buffer', Buffer.from(value).toString('base64')];
  }
  if (ArrayBuffer.isView(value)) {
    if (!(value.buffer instanceof ArrayBuffer)) {
      throw new TypeError('Unsupported shared publication buffer');
    }
    const bytes = Buffer.from(value.buffer, value.byteOffset, value.byteLength);
    return ['view', Object.prototype.toString.call(value), bytes.toString('base64')];
  }
  if (ancestors.has(value)) {
    throw new TypeError('Cyclic publication value');
  }
  ancestors.add(value);
  try {
    if (value instanceof Map) {
      return ['map', Array.from(value, ([key, item]) => [encode(key, ancestors), encode(item, ancestors)])];
    }
    if (value instanceof Set) {
      return ['set', Array.from(value, (item) => encode(item, ancestors))];
    }
    const array = Array.isArray(value);
    const prototype = Object.getPrototypeOf(value);
    if (!array && prototype !== Object.prototype && prototype !== null) {
      throw new TypeError('Unsupported publication object: ' + Object.prototype.toString.call(value));
    }
    if (Object.getOwnPropertySymbols(value).length) {
      throw new TypeError('Unsupported publication symbol key');
    }
    // Explicit indices and length distinguish holes from undefined and trailing empty slots.
    const fields = Object.keys(value)
      .sort()
      .map((key) => {
        const descriptor = Object.getOwnPropertyDescriptor(value, key)!;
        if (!('value' in descriptor)) {
          throw new TypeError('Unsupported publication accessor: ' + key);
        }
        return [key, encode(descriptor.value, ancestors)];
      });
    return array ? ['array', value.length, fields] : ['object', fields];
  } finally {
    ancestors.delete(value);
  }
}

/** Hash one row at a time. JSON escapes newlines inside strings, keeping row boundaries unambiguous. */
export function batchDigest(rows: readonly object[]): string {
  const hash = createHash('sha256').update('lakeflow-publication-v1\n');
  const ancestors = new Set<object>();
  for (const row of rows) {
    hash.update(JSON.stringify(encode(row, ancestors))).update('\n');
  }
  return hash.digest('hex');
}
