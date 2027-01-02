type Value = string | null;
type Call = {
  readonly id: string;
  readonly worker: string;
  readonly start: number;
  readonly end: number;
  /** A failed operation had no effect. An unknown write may still commit. */
  readonly outcome: 'ok' | 'failed' | 'unknown';
};
export type RegisterOperation = Call &
  (
    | { readonly kind: 'read'; readonly value: Value }
    | { readonly kind: 'write'; readonly value: Value }
    | { readonly kind: 'cas'; readonly expected: Value; readonly value: Value; readonly applied?: boolean }
  );

export interface Verdict {
  readonly verdict: 'valid' | 'invalid' | 'inconclusive';
  readonly states: number;
  readonly order?: readonly string[];
  readonly reason?: string;
}

function isValue(value: unknown): value is Value {
  return typeof value === 'string' || value === null;
}

function validate(history: readonly RegisterOperation[]) {
  if (!Array.isArray(history)) {
    throw new TypeError('Expected an array of register operations');
  }
  const ids = new Set<string>();
  for (const op of history) {
    if (
      !op ||
      typeof op.id !== 'string' ||
      !op.id ||
      ids.has(op.id) ||
      typeof op.worker !== 'string' ||
      !op.worker ||
      !Number.isSafeInteger(op.start) ||
      !Number.isSafeInteger(op.end) ||
      op.start < 0 ||
      op.end < op.start ||
      !['read', 'write', 'cas'].includes(op.kind) ||
      !isValue(op.value) ||
      !['ok', 'failed', 'unknown'].includes(op.outcome) ||
      (op.kind === 'cas' &&
        (!isValue(op.expected) || (op.outcome === 'ok' && typeof op.applied !== 'boolean')))
    ) {
      throw new TypeError('Invalid register operation at index ' + ids.size);
    }
    ids.add(op.id);
  }
}

function effects(op: RegisterOperation, current: Value): Value[] {
  if (op.outcome === 'unknown') {
    if (op.kind === 'read' || (op.kind === 'cas' && op.expected !== current)) {
      return [current];
    }
    return [current, op.value];
  }
  if (op.kind === 'read') {
    return current === op.value ? [current] : [];
  }
  if (op.kind === 'write') {
    return [op.value];
  }
  if ((current === op.expected) !== op.applied) {
    return [];
  }
  return [op.applied ? op.value : current];
}

/** Search real-time-respecting serial orders for one register. Equal clock ticks may overlap. */
export function checkRegister(
  history: readonly RegisterOperation[],
  { initial = null, maxStates = 50000 }: { initial?: Value; maxStates?: number } = {},
): Verdict {
  validate(history);
  if (!isValue(initial) || !Number.isSafeInteger(maxStates) || maxStates < 1) {
    throw new RangeError('Invalid register settings');
  }
  const ops = history.filter((op) => op.outcome !== 'failed').sort((a, b) => a.end - b.end);
  if (ops.length > 512) {
    return { verdict: 'inconclusive', states: 0, reason: 'Check at most 512 operations per register' };
  }
  const bits = ops.map((_, i) => 1n << BigInt(i));
  // A timeout ends the caller's wait, not necessarily the operation.
  const prior = ops.map((op) =>
    ops.reduce(
      (mask, other, i) => (other.outcome === 'ok' && other.end < op.start ? mask | bits[i]! : mask),
      0n,
    ),
  );
  const order: string[] = [];
  const explored = new Set<string>();
  let exhausted = false;
  function search(done: bigint, current: Value): boolean {
    if (order.length === ops.length) {
      return true;
    }
    const state = done.toString(36) + ':' + JSON.stringify(current);
    if (explored.has(state)) {
      return false;
    }
    if (explored.size >= maxStates) {
      exhausted = true;
      return false;
    }
    explored.add(state);
    for (const [i, op] of ops.entries()) {
      if (done & bits[i]! || (prior[i]! & done) !== prior[i]) {
        continue;
      }
      for (const value of effects(op, current)) {
        order.push(op.id);
        if (search(done | bits[i]!, value)) {
          return true;
        }
        order.pop();
        if (exhausted) {
          return false;
        }
      }
    }
    return false;
  }
  const ok = search(0n, initial);
  const states = explored.size;
  if (ok) {
    return { verdict: 'valid', states, order };
  }
  return exhausted
    ? { verdict: 'inconclusive', states, reason: 'State budget exhausted' }
    : { verdict: 'invalid', states, reason: 'No serial order explains the observed register values' };
}

export type DeliveryEvent =
  | { kind: 'claim'; epoch: bigint }
  | { kind: 'effect'; epoch: bigint; token: string; sink: string; from: bigint; to: bigint }
  | { kind: 'ack'; epoch: bigint; to: bigint };

function validateDeliverySettings(
  events: readonly DeliveryEvent[],
  sinks: readonly string[],
  start: bigint,
  expectedEnd?: bigint,
) {
  if (
    !Array.isArray(events) ||
    !Array.isArray(sinks) ||
    !sinks.length ||
    new Set(sinks).size !== sinks.length ||
    sinks.some((s) => typeof s !== 'string' || !s) ||
    typeof start !== 'bigint' ||
    start < 0n ||
    (expectedEnd !== undefined && (typeof expectedEnd !== 'bigint' || expectedEnd < start))
  ) {
    throw new Error('Invalid delivery settings');
  }
}

function validateEvent(event: DeliveryEvent, index: number) {
  if (
    !event ||
    typeof event.epoch !== 'bigint' ||
    (event.kind === 'effect' &&
      (typeof event.from !== 'bigint' ||
        typeof event.sink !== 'string' ||
        typeof event.token !== 'string')) ||
    (event.kind !== 'claim' && typeof event.to !== 'bigint')
  ) {
    throw new TypeError('Invalid event at index ' + index);
  }
}

/** Observe actual durable effects in commit order, not attempted or replayed writes. */
export function checkDeliveries(
  events: readonly DeliveryEvent[],
  sinks: readonly string[],
  start = 0n,
  expectedEnd?: bigint,
) {
  validateDeliverySettings(events, sinks, start, expectedEnd);
  const positions = new Map<string, bigint>(sinks.map((s) => [s, start]));
  const tokens = new Set<string>();
  let epoch = 0n,
    offset = start;
  for (const [index, event] of events.entries()) {
    validateEvent(event, index);
    const invalid = (reason: string) => ({ ok: false as const, index, reason, offset });
    if (event.kind === 'claim') {
      if (event.epoch <= epoch) {
        return invalid('non-increasing writer epoch');
      }
      epoch = event.epoch;
    } else if (!epoch || event.epoch !== epoch) {
      return invalid('stale writer');
    } else if (event.kind === 'effect') {
      const id = JSON.stringify([event.sink, event.token]);
      if (!event.token || tokens.has(id)) {
        return invalid('duplicate effect');
      }
      if (positions.get(event.sink) !== event.from || event.to <= event.from) {
        return invalid('noncontiguous sink range');
      }
      tokens.add(id);
      positions.set(event.sink, event.to);
    } else if (event.kind === 'ack') {
      if (event.to <= offset || [...positions.values()].some((p) => p < event.to)) {
        return invalid('unconfirmed source acknowledgement');
      }
      offset = event.to;
    } else {
      throw new TypeError('Invalid delivery event');
    }
  }
  if (
    expectedEnd !== undefined &&
    (offset !== expectedEnd || [...positions.values()].some((p) => p !== expectedEnd))
  ) {
    return { ok: false as const, index: events.length, reason: 'incomplete delivery', offset };
  }
  return { ok: true as const, offset, positions };
}

/** Reduce a reproducible failure by re-running candidates against the same assertion. */
export async function minimize<T>(
  steps: readonly T[],
  fails: (steps: readonly T[]) => boolean | Promise<boolean>,
) {
  let result = [...steps];
  if (!(await fails(result))) {
    throw new Error('The original scenario must reproduce the failure');
  }
  for (let width = Math.max(1, Math.floor(result.length / 2)); width >= 1; width = Math.floor(width / 2)) {
    for (let i = 0; i < result.length;) {
      const smaller = result.slice(0, i).concat(result.slice(i + width));
      if (await fails(smaller)) {
        result = smaller;
        i = 0;
      } else {
        i += width;
      }
    }
  }
  return result;
}
