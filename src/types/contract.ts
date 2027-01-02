import type { Column, Kind } from './index.js';
import { checkScale } from './logical.js';

type ProjectedField = { readonly name: string; readonly type: unknown } & (
  | { readonly required: boolean; readonly nullable?: never }
  | { readonly nullable: boolean; readonly required?: never }
);

/** The shared shape of toIceberg(contract) and toArrow(contract) from data-contracts-typescript. */
export interface ContractProjection {
  readonly fields: readonly ProjectedField[];
}

function decimal(precision: number, scale: number): Kind {
  checkScale(scale, precision);
  return { kind: 'decimal', precision, scale };
}

const physical = new Map<string, Kind>([
  ['boolean', 'bool'],
  ['bool', 'bool'],
  ['int', 'int32'],
  ['int32', 'int32'],
  ['long', 'int64'],
  ['int64', 'int64'],
  ['uint64', 'uint64'],
  ['double', 'float64'],
  ['float64', 'float64'],
  ['string', 'string'],
  ['utf8', 'string'],
  ['binary', 'bytes'],
]);

function projectedType(type: unknown): Kind {
  if (typeof type === 'string') {
    const native = physical.get(type);
    if (native) {
      return native;
    }
    if (type === 'timestamptz' || type === 'timestamptz_ns') {
      return { kind: 'timestamp', unit: type === 'timestamptz' ? 'us' : 'ns' };
    }
    const match = /^decimal\((\d+),\s*(\d+)\)$/.exec(type);
    if (match) {
      return decimal(Number(match[1]), Number(match[2]));
    }
  }
  if (type && typeof type === 'object' && 'kind' in type) {
    if (
      type.kind === 'decimal' &&
      'precision' in type &&
      'scale' in type &&
      typeof type.precision === 'number' &&
      typeof type.scale === 'number'
    ) {
      return decimal(type.precision, type.scale);
    }
    if (type.kind === 'timestamp' && 'timezone' in type && type.timezone === 'UTC' && 'unit' in type) {
      const { unit } = type;
      if (unit === 's' || unit === 'ms' || unit === 'us' || unit === 'ns') {
        return { kind: 'timestamp', unit };
      }
    }
  }
  throw new TypeError('Expected a supported scalar or UTC timestamp, received ' + JSON.stringify(type));
}

/** Map physical names, nullability, decimal precision and timestamp units to a record. */
export function contractColumns(projection: ContractProjection): Column[] {
  if (!Array.isArray(projection?.fields) || !projection.fields.length) {
    throw new TypeError('Expected an Iceberg or Arrow projection with fields');
  }
  const names = new Set<string>();
  return projection.fields.map((field: ProjectedField) => {
    const { name, type } = field;
    if (typeof name !== 'string' || !name || !name.isWellFormed() || names.has(name)) {
      throw new TypeError('Expected a distinct physical column name, received ' + name);
    }
    names.add(name);
    const hasRequired = 'required' in field;
    const hasNullable = 'nullable' in field;
    if (hasRequired === hasNullable || typeof (hasRequired ? field.required : field.nullable) !== 'boolean') {
      throw new TypeError(name + ': specify either required or nullable');
    }
    const nullable = field.nullable ?? !field.required;
    try {
      return { name, nullable, type: projectedType(type) };
    } catch (cause) {
      throw new TypeError(name + ': ' + (cause as Error).message, { cause });
    }
  });
}
