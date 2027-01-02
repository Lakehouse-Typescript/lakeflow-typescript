import * as delta from 'delta-typescript';
import { BranchError, type Row } from './model.js';

// The public factory brands scalars with a non-enumerable symbol. Match the
// actual brand, since an ordinary Variant object may have the very same fields.
const scalarTag =
  typeof delta.variantScalarValue === 'function'
    ? Object.getOwnPropertySymbols(delta.variantScalarValue({ type: 'date', value: 0 }))[0]
    : undefined;

export function isScalar(value: unknown): value is delta.VariantScalar {
  if (!value || typeof value !== 'object') {
    return false;
  }
  if (scalarTag && Object.hasOwn(value, scalarTag)) {
    return true;
  }
  // Another copy of the writer has a different private symbol. Cloning a
  // foreign scalar as an ordinary object would silently change its type.
  if (Object.hasOwn(value, 'type') && Object.isFrozen(value)) {
    for (const tag of Object.getOwnPropertySymbols(value)) {
      const descriptor = Object.getOwnPropertyDescriptor(value, tag)!;
      if (tag.description === 'Variant scalar' && !descriptor.enumerable && descriptor.value === true) {
        throw new BranchError(
          'INVALID',
          'Use variantScalarValue from the same delta-typescript installation as Lakebranch',
        );
      }
    }
  }
  return false;
}

export function isVariantNull(value: unknown) {
  if (typeof value !== 'symbol') {
    return false;
  }
  if (value === delta.VARIANT_NULL) {
    return true;
  }
  throw new BranchError(
    'INVALID',
    'Use VARIANT_NULL from the same delta-typescript installation as Lakebranch for Variant JSON null',
  );
}

export function variantValue(data: unknown) {
  if (data === null && typeof delta.VARIANT_NULL === 'symbol') {
    return delta.VARIANT_NULL;
  }
  if (typeof data === 'object' && data !== null && typeof delta.variantScalarValue === 'function') {
    const d = data as Row;
    const valid =
      d.type === 'decimal'
        ? Object.keys(d).length === 3 && typeof d.unscaled === 'bigint' && Number.isInteger(d.scale)
        : Object.keys(d).length === 2 &&
          (d.type === 'date' || d.type === 'float'
            ? typeof d.value === 'number'
            : d.type === 'uuid'
              ? typeof d.value === 'string'
              : typeof d.type === 'string' &&
                ['time', 'timestamp', 'timestamptz', 'timestamp_ns', 'timestamptz_ns'].includes(d.type) &&
                typeof d.value === 'bigint');
    if (valid) {
      return delta.variantScalarValue(data as delta.VariantScalarInput);
    }
  }
  throw new Error('Invalid $variant value');
}

// Carry type information through exact row comparisons and temporary
// storage. Escape an ordinary one-field record with this name.
function visit(value: unknown, restore: boolean): unknown {
  if (isVariantNull(value)) {
    return { $variant: null };
  }
  if (!value || typeof value !== 'object' || value instanceof Date || ArrayBuffer.isView(value)) {
    return value;
  }
  if (isScalar(value)) {
    return { $variant: { ...value } };
  }
  if (value instanceof Map) {
    let copy: Map<unknown, unknown> | undefined;
    for (const [key, item] of value) {
      const mappedKey = visit(key, restore);
      const mappedItem = visit(item, restore);
      if (!copy && (!Object.is(key, mappedKey) || !Object.is(item, mappedItem))) {
        // Preserve iteration order even when the key itself needs escaping.
        copy = new Map();
        for (const [prior, entry] of value) {
          if (Object.is(prior, key)) {
            break;
          }
          copy.set(prior, entry);
        }
      }
      copy?.set(mappedKey, mappedItem);
    }
    return copy ?? value;
  }
  if (Array.isArray(value)) {
    let copy: unknown[] | undefined;
    for (let i = 0; i < value.length; i++) {
      const item = visit(value[i], restore);
      if (!Object.is(item, value[i])) {
        copy ??= value.slice();
        copy[i] = item;
      }
    }
    return copy ?? value;
  }
  if (Object.getPrototypeOf(value) !== Object.prototype && Object.getPrototypeOf(value) !== null) {
    return value;
  }
  const record = value as Row;
  const names = Object.keys(record);
  if (names.length === 1 && names[0] === '$variant') {
    const data = record.$variant;
    if (!restore) {
      return { $variant: [visit(data, false)] };
    }
    return Array.isArray(data) ? { $variant: visit(data[0], true) } : variantValue(data);
  }
  let copy: Row | undefined;
  for (const name of names) {
    const item = record[name];
    const mapped = visit(item, restore);
    if (!Object.is(mapped, item)) {
      copy ??= { ...record };
      copy[name] = mapped;
    }
  }
  return copy ?? record;
}

export function packVariants(row: Row): Row {
  return visit(row, false) as Row;
}

export function unpackVariants(row: Row): Row {
  return visit(row, true) as Row;
}
