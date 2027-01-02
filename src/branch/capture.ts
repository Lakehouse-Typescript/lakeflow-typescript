import { BranchError, type Row } from './model.js';
import { isScalar, isVariantNull } from './variant.js';

const active = Symbol('currently copying');

// Capture the input before acquiring the lease. Reading each field once
// matters for getters, and a shared buffer can change while the writer awaits I/O.
export function captureRows(input: readonly object[]): Row[] {
  const copies = new Map<object, unknown>();

  function copy(value: unknown): unknown {
    if (typeof value === 'function') {
      throw new BranchError('INVALID', 'Provide data values for row fields');
    }
    if (isVariantNull(value) || !value || typeof value !== 'object') {
      return value;
    }
    const previous = copies.get(value);
    if (previous === active) {
      throw new BranchError('INVALID', 'Provide acyclic row values');
    }
    if (previous !== undefined) {
      return previous;
    }
    if (isScalar(value)) {
      return value;
    } // The native scalar factory freezes its result.
    copies.set(value, active);
    let result: unknown;
    if (value instanceof Uint8Array) {
      // Buffer.slice() aliases the source. Copy just the requested byte window.
      result = new Uint8Array(value);
    } else if (value instanceof Date) {
      result = new Date(value.getTime());
    } else if (Array.isArray(value)) {
      const items = new Array<unknown>(value.length);
      for (let i = 0; i < items.length; i++) {
        if (Object.hasOwn(value, i)) items[i] = copy(value[i]);
      }
      result = items;
    } else if (value instanceof Map) {
      const entries = new Map();
      for (const [key, item] of value) {
        entries.set(copy(key), copy(item));
      }
      result = entries;
    } else if (value instanceof DataView) {
      result = new DataView(new Uint8Array(value.buffer, value.byteOffset, value.byteLength).slice().buffer);
    } else if (ArrayBuffer.isView(value)) {
      result = (value as NodeJS.TypedArray).slice();
    } else if (value instanceof ArrayBuffer || value instanceof SharedArrayBuffer) {
      result = new Uint8Array(value).slice().buffer;
    } else {
      if (Object.prototype.toString.call(value) !== '[object Object]') {
        throw new BranchError('INVALID', 'Provide records, arrays, maps or scalar row values');
      }
      const record: Row = {};
      for (const name of Object.keys(value)) {
        const item = copy((value as Row)[name]);
        if (name === '__proto__') {
          Object.defineProperty(record, name, {
            value: item,
            enumerable: true,
            configurable: true,
            writable: true,
          });
        } else {
          record[name] = item;
        }
      }
      result = record;
    }
    copies.set(value, result);
    return result;
  }

  if (!Array.isArray(input)) {
    throw new BranchError('INVALID', 'Provide an array of records');
  }
  const rows = new Array<Row>(input.length);
  for (let i = 0; i < rows.length; i++) {
    const row = input[i];
    if (!row || typeof row !== 'object' || Object.prototype.toString.call(row) !== '[object Object]') {
      throw new BranchError('INVALID', 'Provide an array of records');
    }
    rows[i] = copy(row) as Row;
  }
  return rows;
}
