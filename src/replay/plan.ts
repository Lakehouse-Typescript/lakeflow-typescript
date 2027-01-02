import { decode, encode } from './value.js';

export interface PlanOptions {
  /** Unsigned 32-bit seed. Default 1. */
  readonly seed?: number;
  /** Probability of a second delivery after acknowledgement. Default 0.2. */
  readonly duplicateRate?: number;
  /** Probability of suppressing the first acknowledgement. Default 0.1. */
  readonly lostAckRate?: number;
  /** Probability of restarting after the first write, before any retry. Default 0.1. */
  readonly restartRate?: number;
  /** Independently shuffle blocks of this size. Default 1 preserves source order. */
  readonly shuffleWindow?: number;
}

export type WriteStep = {
  readonly type: 'write';
  readonly index: number;
  readonly attempt: number;
  readonly kind: 'initial' | 'retry' | 'duplicate';
  readonly loseAck: boolean;
};

export interface RestartStep {
  readonly type: 'restart';
  readonly index: number;
}

export type Step = WriteStep | RestartStep;

export interface ReplayPlan<T> {
  readonly events: readonly T[];
  readonly options: Required<PlanOptions>;
  readonly steps: readonly Step[];
}

function normalize(options: PlanOptions): Required<PlanOptions> {
  const { seed = 1, duplicateRate = 0.2, lostAckRate = 0.1, restartRate = 0.1, shuffleWindow = 1 } = options;
  if (!Number.isInteger(seed) || seed < 0 || seed > 0xffffffff) {
    throw new RangeError('Expected an unsigned 32-bit seed');
  }
  if (!Number.isSafeInteger(shuffleWindow) || shuffleWindow <= 0) {
    throw new RangeError('Expected a positive integer shuffleWindow');
  }
  for (const rate of [duplicateRate, lostAckRate, restartRate]) {
    if (!Number.isFinite(rate) || rate < 0 || rate > 1)
      throw new RangeError('Expected fault rates in [0, 1]');
  }
  return Object.freeze({ seed, duplicateRate, lostAckRate, restartRate, shuffleWindow });
}

function schedule(size: number, options: Required<PlanOptions>): readonly Step[] {
  const { duplicateRate, lostAckRate, restartRate, shuffleWindow } = options;
  let state = options.seed;
  function random() {
    state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
    return state / 0x100000000;
  }
  const steps: Step[] = [];
  const ids: number[] = [];
  for (let base = 0; base < size; base += shuffleWindow) {
    const count = Math.min(shuffleWindow, size - base);
    for (let i = 0; i < count; ++i) {
      ids[i] = base + i;
    }
    ids.length = count;
    for (let i = ids.length - 1; i > 0; --i) {
      const j = Math.floor(random() * (i + 1));
      [ids[i], ids[j]] = [ids[j]!, ids[i]!];
    }
    for (const index of ids) {
      const loseAck = random() < lostAckRate;
      steps.push({ type: 'write', index, kind: 'initial', attempt: 1, loseAck });
      if (random() < restartRate) {
        steps.push({ type: 'restart', index });
      }
      if (loseAck) {
        steps.push({ type: 'write', index, kind: 'retry', attempt: 2, loseAck: false });
      }
      if (random() < duplicateRate) {
        steps.push({ type: 'write', index, kind: 'duplicate', attempt: loseAck ? 3 : 2, loseAck: false });
      }
    }
  }
  for (const step of steps) {
    Object.freeze(step);
  }
  return Object.freeze(steps);
}

/** Capture input once. Each adapter delivery receives a separate copy. */
export function createPlan<T>(events: readonly T[], options: PlanOptions = {}): ReplayPlan<T> {
  if (!Array.isArray(events)) {
    throw new TypeError('Expected an array of events');
  }
  const normalized = normalize(options);
  const snapshot = Array.from(events, (event) => decode(encode(event)) as T);
  return Object.freeze({
    events: Object.freeze(snapshot),
    options: normalized,
    steps: schedule(snapshot.length, normalized),
  });
}

/** Portable format v1 specifies the scheduling algorithm as well as the input codec. */
export function serializePlan<T>(plan: ReplayPlan<T>): string {
  return JSON.stringify({
    format: 'lakehouse-replay/1',
    options: plan.options,
    events: plan.events.map((event) => encode(event)),
  });
}

export function parsePlan<T = unknown>(text: string): ReplayPlan<T> {
  const data: unknown = JSON.parse(text);
  if (
    data === null ||
    typeof data !== 'object' ||
    !('format' in data) ||
    data.format !== 'lakehouse-replay/1' ||
    !('events' in data) ||
    !Array.isArray(data.events) ||
    !('options' in data) ||
    data.options === null ||
    typeof data.options !== 'object' ||
    Array.isArray(data.options)
  ) {
    throw new TypeError('Expected a lakehouse-replay/1 plan');
  }
  const options = data.options as PlanOptions;
  const required = Object.keys(normalize({}));
  if (
    required.length !== Object.keys(options).length ||
    !required.every((field) => Object.hasOwn(options, field))
  ) {
    throw new TypeError('Expected a complete set of plan options');
  }
  const settings = normalize(options);
  const events = data.events.map((item) => decode(item) as T);
  return Object.freeze({
    events: Object.freeze(events),
    options: settings,
    steps: schedule(events.length, settings),
  });
}
