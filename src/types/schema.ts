import type { Column, Kind } from './index.js';
import { places } from './logical.js';

// JSON Schema's numeric limits cannot constrain strings. Partition positive integers by
// their first digit below the bound, plus the bound itself, using only exact digits.
function positiveThrough(limit: string): string {
  const alternatives = ['[1-9][0-9]{0,' + (limit.length - 2) + '}', limit];
  for (let i = 0; i < limit.length; i++) {
    const low = i === 0 ? 1 : 0;
    const high = Number(limit[i]) - 1;
    if (high < low) {
      continue;
    }
    const digit = high === low ? String(low) : '[' + low + '-' + high + ']';
    alternatives.push(limit.slice(0, i) + digit + '[0-9]{' + (limit.length - i - 1) + '}');
  }
  return '(?:' + alternatives.join('|') + ')';
}

const signed =
  '^(?:0|' + positiveThrough('9223372036854775807') + '|-' + positiveThrough('9223372036854775808') + ')$';
const unsigned = '^(?:0|' + positiveThrough('18446744073709551615') + ')$';

function property(type: Kind): { type: string; [keyword: string]: unknown } {
  switch (type) {
    case 'int32':
      return { type: 'integer', minimum: -2147483648, maximum: 2147483647 };
    case 'int64':
    case 'uint64':
      return { type: 'string', pattern: type === 'uint64' ? unsigned : signed };
    case 'float64':
      return { type: 'number' };
    case 'bool':
      return { type: 'boolean' };
    case 'string':
      return { type: 'string' };
    case 'bytes':
      return {
        type: 'string',
        contentEncoding: 'base64',
        pattern: '^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/][AQgw]==|[A-Za-z0-9+/]{2}[AEIMQUYcgkosw048]=)?$',
      };
  }
  if (type.kind === 'decimal') {
    const width = type.precision - type.scale;
    const integer = width === 0 ? '0' : '(?:0|[1-9][0-9]{0,' + (width - 1) + '})';
    const fraction = type.scale === 0 ? '' : '\\.[0-9]{' + type.scale + '}';
    return { type: 'string', pattern: '^-?' + integer + fraction + '$' };
  }
  const width = places(type.unit);
  const fraction = width === 0 ? '' : '\\.[0-9]{' + width + '}';
  return {
    type: 'string',
    format: 'date-time',
    pattern: '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-5][0-9]:[0-5][0-9]' + fraction + 'Z$',
  };
}

/** An embeddable JSON Schema for record.encode(row), including optional nullable properties. */
export function payloadSchema(columns: readonly Column[]) {
  const properties: Record<string, Record<string, unknown>> = Object.fromEntries(
    columns.map(({ name, type, nullable }) => {
      const schema = property(type);
      return [name, nullable ? { ...schema, type: [schema.type, 'null'] } : schema];
    }),
  );
  return {
    type: 'object' as const,
    properties,
    required: columns.filter((column) => !column.nullable).map((column) => column.name),
    additionalProperties: false as const,
  };
}
